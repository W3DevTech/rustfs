// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The backup service against a real erasure-coded `ECStore` and `FakeDrive`.

#![recursion_limit = "256"]

use rustfs_backup::storage::BackupStorage;
use rustfs_backup::{
    BackupConfig, BackupService, BackupState, BucketSelector, CycleEnd, EcStoreBackend, InventoryError, ObjectLocation,
};
use rustfs_gdrive_client::FOLDER_MIME_TYPE;
use rustfs_gdrive_client::fake_drive::FakeDrive;
use rustfs_test_utils::TestECStoreEnv;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// ECStore futures are deep in debug builds; run each test on a runtime with generous stacks.
fn run_with_large_stack<F, Fut>(test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    const STACK_BYTES: usize = 64 * 1024 * 1024;
    std::thread::Builder::new()
        .name("ecstore-backup-test".to_string())
        .stack_size(STACK_BYTES)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK_BYTES)
                .enable_all()
                .build()
                .expect("build the test runtime");
            runtime.block_on(test());
        })
        .expect("spawn the test thread")
        .join()
        .expect("the test body finishes without panicking");
}

fn config(drive: &FakeDrive) -> BackupConfig {
    BackupConfig {
        credentials: rustfs_backup::config::Secret::new("{}".to_string()),
        shared_drive_id: drive.drive_id().to_string(),
        root_folder_id: None,
        deployment_id: "dep-it".to_string(),
        buckets: BucketSelector::All,
        reconcile_interval: Duration::from_secs(3600),
        gc_interval: Duration::from_secs(7 * 24 * 3600),
        delete_retention_days: 30,
        max_daily_upload_bytes: u64::MAX,
        workers: 2,
        qps: 100,
    }
}

fn content_files(drive: &FakeDrive) -> Vec<rustfs_gdrive_client::fake_drive::FakeFileView> {
    drive
        .files()
        .into_iter()
        .filter(|file| file.mime_type != FOLDER_MIME_TYPE && !file.trashed)
        .collect()
}

fn content_of(drive: &FakeDrive, key: &str) -> Vec<u8> {
    let hash = rustfs_backup::layout::key_hash(key);
    let file = content_files(drive)
        .into_iter()
        .find(|file| file.app_properties.get(rustfs_backup::layout::PROP_KEY_HASH) == Some(&hash))
        .unwrap_or_else(|| panic!("no Drive file for {key}"));
    file.content.to_vec()
}

// One test, one store: ECStore publishes process-wide state at startup, so a second store in the same
// process would panic under `cargo test` (nextest isolates tests by process, `cargo test` does not).
#[test]
fn backs_up_a_real_store_and_recognizes_its_own_stamps() {
    run_with_large_stack(backs_up_a_real_store_and_recognizes_its_own_stamps_body);
}

async fn backs_up_a_real_store_and_recognizes_its_own_stamps_body() {
    let env = TestECStoreEnv::builder().prefix("rustfs_backup_it").build().await;
    env.make_bucket("photos", false).await;
    env.make_bucket("docs", true).await;
    let small = b"small object".to_vec();
    let large: Vec<u8> = (0..20_000u32).map(|n| u8::try_from(n % 251).unwrap_or(0)).collect();
    env.put_object_bytes("photos", "a/small.txt", small.clone()).await;
    env.put_object_bytes("photos", "large.bin", large.clone()).await;
    env.put_object_bytes("docs", "report.txt", b"v1".to_vec()).await;
    env.put_object_bytes("docs", "report.txt", b"version two".to_vec()).await;

    let drive = FakeDrive::start().await.expect("start fake drive");
    let backend = Arc::new(EcStoreBackend::new(env.ecstore.clone()));
    let service = BackupService::with_client(&config(&drive), backend.clone(), drive.client().expect("drive client"));
    let cancel = CancellationToken::new();

    // First pass: every object, and only the latest version of a versioned key.
    let first = service.run_once(&cancel).await.expect("first pass");
    assert_eq!(first.end, CycleEnd::Completed);
    assert_eq!((first.uploaded, first.failed), (3, 0), "{first:?}");
    assert_eq!(content_of(&drive, "a/small.txt"), small);
    assert_eq!(content_of(&drive, "large.bin"), large);
    assert_eq!(content_of(&drive, "report.txt"), b"version two".to_vec());

    // The stamps written to xl.meta are read back through the walk: nothing is uploaded again.
    drive.clear_journal();
    let second = service.run_once(&cancel).await.expect("second pass");
    assert_eq!((second.uploaded, second.up_to_date), (0, 3), "{second:?}");
    assert!(
        drive.journal().is_empty(),
        "an up-to-date store costs no Drive calls: {:?}",
        drive.journal()
    );

    // An overwrite drops the status record with the old metadata; the same Drive file is updated.
    let items_before = drive.files().len();
    let updated = b"small object, edited".to_vec();
    env.put_object_bytes("photos", "a/small.txt", updated.clone()).await;
    // An overwrite drops the record with the old metadata, so before the next pass the edited key is local with no backup.
    let pending = backend
        .inventory_page("photos", "a/", None, 100)
        .await
        .expect("inventory of a/");
    let row = pending.entries.first().expect("a/small.txt is listed");
    assert_eq!(row.key, "a/small.txt");
    assert_eq!(
        (row.classification.location, row.classification.backup_state),
        (ObjectLocation::Local, BackupState::None)
    );
    let third = service.run_once(&cancel).await.expect("third pass");
    assert_eq!((third.uploaded, third.up_to_date), (1, 2), "{third:?}");
    assert_eq!(content_of(&drive, "a/small.txt"), updated);
    assert_eq!(drive.files().len(), items_before, "the item count stays flat");

    // The leader lock excludes a second pass until it is released.
    let lease = backend
        .acquire_leader(Duration::from_secs(5))
        .await
        .expect("acquire the leader lock")
        .expect("nobody else leads");
    assert!(!lease.is_lost());
    drive.clear_journal();
    let blocked = service.run_once(&cancel).await.expect("pass while another node leads");
    assert_eq!(blocked.end, CycleEnd::NotLeader);
    assert!(drive.journal().is_empty(), "a node that is not the leader must not touch Drive");
    drop(lease);
    let after = service.run_once(&cancel).await.expect("pass after the lock is released");
    assert_eq!((after.end, after.failed), (CycleEnd::Completed, 0), "{after:?}");

    inventory_reports_where_each_object_lives(&backend).await;
    resumes_a_real_walk_from_a_saved_cursor(&env, &backend).await;
}

/// The console inventory against the real listing: backed-up objects are local and on Drive, pages resume
/// strictly after the marker, and an unknown or internal bucket is `NoSuchBucket`.
async fn inventory_reports_where_each_object_lives(backend: &Arc<EcStoreBackend>) {
    let page = backend.inventory_page("photos", "", None, 100).await.expect("full inventory");
    let keys: Vec<&str> = page.entries.iter().map(|entry| entry.key.as_str()).collect();
    assert_eq!(keys, ["a/small.txt", "large.bin"]);
    assert!(!page.truncated && page.next_marker.is_none(), "{page:?}");
    for entry in &page.entries {
        assert_eq!(entry.classification.location, ObjectLocation::LocalAndDrive, "{}", entry.key);
        assert_eq!(entry.classification.backup_state, BackupState::Current, "{}", entry.key);
        assert!(entry.classification.drive_file_id.is_some() && entry.classification.backed_up_at.is_some());
        assert!(entry.last_modified.as_deref().is_some_and(|time| time.ends_with('Z')), "{entry:?}");
        assert!(!entry.etag.is_empty() && !entry.etag.contains('"'), "{entry:?}");
    }

    let first = backend.inventory_page("photos", "", None, 1).await.expect("first page");
    assert_eq!(first.entries.len(), 1);
    assert!(first.truncated, "{first:?}");
    let marker = first.next_marker.clone().expect("a truncated page names its marker");
    assert_eq!(marker, "a/small.txt");
    let second = backend
        .inventory_page("photos", "", Some(&marker), 1)
        .await
        .expect("second page");
    assert_eq!(second.entries.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>(), ["large.bin"]);
    assert!(!second.truncated && second.next_marker.is_none(), "{second:?}");

    // An overwritten key lists once, as its latest version.
    let docs = backend
        .inventory_page("docs", "", None, 100)
        .await
        .expect("overwritten-key inventory");
    assert_eq!(docs.entries.len(), 1, "{docs:?}");
    assert_eq!(docs.entries[0].size, Some(11), "{docs:?}");

    assert_eq!(
        backend.inventory_page("no-such-bucket", "", None, 10).await,
        Err(InventoryError::NoSuchBucket)
    );
    assert_eq!(
        backend.inventory_page(".rustfs.sys", "", None, 10).await,
        Err(InventoryError::NoSuchBucket)
    );
}

/// A pass that stops on the upload budget leaves a cursor in the real config store; the next pass
/// starts the real `ECStore::walk` after it and finishes the bucket.
async fn resumes_a_real_walk_from_a_saved_cursor(env: &TestECStoreEnv, backend: &Arc<EcStoreBackend>) {
    const KEYS: [&str; 6] = ["k1", "k2", "k3", "k4", "k5", "k6"];
    env.make_bucket("multi", false).await;
    for key in KEYS {
        env.put_object_bytes("multi", key, key.repeat(5).into_bytes()).await;
    }

    let drive = FakeDrive::start().await.expect("start fake drive for the cursor test");
    let mut limited = config(&drive);
    limited.buckets = BucketSelector::Only(BTreeSet::from(["multi".to_string()]));
    // One worker walks in batches of four; the budget admits exactly one batch (4 x 10 bytes).
    limited.workers = 1;
    limited.max_daily_upload_bytes = 45;
    let cancel = CancellationToken::new();
    let first_service = BackupService::with_client(&limited, backend.clone(), drive.client().expect("drive client"));

    let paused = first_service.run_once(&cancel).await.expect("budget-limited pass");

    assert!(matches!(paused.end, CycleEnd::Paused { .. }), "{paused:?}");
    assert_eq!((paused.uploaded, paused.failed), (4, 0), "{paused:?}");
    let saved = backend
        .load_cursor("multi")
        .await
        .expect("read the cursor")
        .expect("a finished batch leaves a cursor");
    assert_eq!(saved, b"v1\nk4".to_vec(), "the cursor is the last key of the finished batch");

    // A restarted node: a fresh service with a fresh budget picks the cursor up from the store.
    limited.max_daily_upload_bytes = u64::MAX;
    let second_service = BackupService::with_client(&limited, backend.clone(), drive.client().expect("drive client"));
    drive.clear_journal();
    let resumed = second_service.run_once(&cancel).await.expect("resumed pass");

    assert_eq!(resumed.end, CycleEnd::Completed, "{resumed:?}");
    assert_eq!(
        (resumed.scanned, resumed.uploaded, resumed.up_to_date, resumed.failed),
        (2, 2, 0, 0),
        "the walk starts after the cursor: {resumed:?}"
    );
    assert!(
        backend.load_cursor("multi").await.expect("read the cursor").is_none(),
        "a bucket walked to its end clears the cursor"
    );
    for key in KEYS {
        assert_eq!(content_of(&drive, key), key.repeat(5).into_bytes(), "content of {key}");
    }
}
