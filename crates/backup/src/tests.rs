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

//! Behavior of the backup service against an in-memory store and `FakeDrive`.

use crate::config::{BackupConfig, BucketSelector, Secret};
use crate::fake_store::FakeStore;
use crate::hint::{HINT_QUEUE_CAPACITY, Hint};
use crate::layout::{PROP_DELETED_AT, PROP_KEY_HASH, decode_blob, key_hash};
use crate::reconciler::{CycleEnd, CycleReport};
use crate::service::BackupService;
use crate::status::{Location, StatusRead};
use rustfs_gdrive_client::fake_drive::{FakeDrive, FakeFileView, FakeOp, Fault, FaultKind};
use rustfs_gdrive_client::{FOLDER_MIME_TYPE, PropertyUpdate};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const BUCKET: &str = "photos";
const DEPLOYMENT: &str = "dep-1";

struct Harness {
    drive: FakeDrive,
    store: Arc<FakeStore>,
    service: BackupService<FakeStore>,
    cancel: CancellationToken,
}

fn config(drive: &FakeDrive) -> BackupConfig {
    BackupConfig {
        credentials: Secret::new("{}".to_string()),
        shared_drive_id: drive.drive_id().to_string(),
        root_folder_id: None,
        deployment_id: DEPLOYMENT.to_string(),
        buckets: BucketSelector::All,
        reconcile_interval: Duration::from_millis(50),
        gc_interval: Duration::from_secs(7 * 24 * 3600),
        delete_retention_days: 30,
        max_daily_upload_bytes: u64::MAX,
        workers: 2,
        qps: 100,
    }
}

async fn harness_with(configure: impl FnOnce(&mut BackupConfig)) -> Harness {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let store = Arc::new(FakeStore::default());
    let mut config = config(&drive);
    configure(&mut config);
    let client = drive.client().expect("build drive client");
    let service = BackupService::with_client(&config, store.clone(), client).with_startup_delay(Duration::ZERO);
    Harness {
        drive,
        store,
        service,
        cancel: CancellationToken::new(),
    }
}

async fn harness() -> Harness {
    harness_with(|_| {}).await
}

impl Harness {
    async fn pass(&self) -> CycleReport {
        self.service.run_once(&self.cancel).await.expect("run a backup pass")
    }

    fn content_files(&self) -> Vec<FakeFileView> {
        self.drive
            .files()
            .into_iter()
            .filter(|file| file.mime_type != FOLDER_MIME_TYPE)
            .collect()
    }

    fn live_files(&self) -> Vec<FakeFileView> {
        self.content_files().into_iter().filter(|file| !file.trashed).collect()
    }
}

fn drive_file_id(status: StatusRead) -> String {
    match status {
        StatusRead::Valid(status) => match status.location {
            Location::Drive(id) => id,
            Location::Tier => panic!("expected a Drive location"),
        },
        other => panic!("expected a valid status, got {other:?}"),
    }
}

#[tokio::test]
async fn first_pass_uploads_every_object_and_stamps_it() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.store.put(BUCKET, "dir/b.txt", b"bravo bravo");
    h.store.put(BUCKET, "dir/sub/c.txt", b"");

    let report = h.pass().await;

    assert_eq!(report.end, CycleEnd::Completed);
    assert_eq!((report.scanned, report.uploaded, report.failed), (3, 3, 0));
    assert_eq!(report.bytes_uploaded, 16);
    assert!(!h.store.leader_held(), "the lease is released when the pass ends");

    let files = h.live_files();
    assert_eq!(files.len(), 3);
    for (key, body) in [
        ("a.txt", &b"alpha"[..]),
        ("dir/b.txt", b"bravo bravo"),
        ("dir/sub/c.txt", b""),
    ] {
        let object = h.store.object(BUCKET, key);
        let file_id = drive_file_id(h.store.status(BUCKET, key));
        let file = h.drive.file(&file_id).expect("the recorded file exists");
        assert_eq!(file.content.as_ref(), body, "content of {key}");
        assert_eq!(file.app_properties.get(PROP_KEY_HASH), Some(&key_hash(key)));
        let meta = decode_blob(&file.properties).expect("restore metadata is on the file");
        assert_eq!((meta.key.as_str(), meta.bucket.as_str()), (key, BUCKET));
        assert_eq!(meta.etag, object.etag);
        assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
        assert_eq!(meta.user_metadata.get("x-amz-meta-origin").map(String::as_str), Some("test"));
    }
}

#[tokio::test]
async fn files_live_under_the_deployment_backup_bucket_folders() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"x");
    h.pass().await;

    let file = h.live_files().pop().expect("one backup file");
    let mut names = Vec::new();
    let mut current = file.parents.first().cloned().expect("file has a parent");
    while current != h.drive.drive_id() {
        let folder = h.drive.file(&current).expect("folder exists");
        names.push(folder.name.clone());
        current = folder.parents.first().cloned().expect("folder has a parent");
    }
    assert_eq!(names, vec![BUCKET.to_string(), "backup".to_string(), format!("rustfs-{DEPLOYMENT}")]);
}

#[tokio::test]
async fn an_unchanged_bucket_causes_no_drive_writes_on_the_next_pass() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.store.put(BUCKET, "b.txt", b"bravo");
    h.pass().await;
    h.drive.clear_journal();

    let report = h.pass().await;

    assert_eq!((report.uploaded, report.up_to_date), (0, 2));
    assert!(
        h.drive.journal().is_empty(),
        "no Drive call for up-to-date objects: {:?}",
        h.drive.journal()
    );
}

#[tokio::test]
async fn an_overwrite_updates_the_same_drive_file_in_place() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"first");
    h.pass().await;
    let original = drive_file_id(h.store.status(BUCKET, "a.txt"));
    let items_before = h.drive.files().len();

    h.store.overwrite(BUCKET, "a.txt", b"second version");
    let report = h.pass().await;

    assert_eq!(report.uploaded, 1);
    assert_eq!(drive_file_id(h.store.status(BUCKET, "a.txt")), original, "same file, found by key hash");
    assert_eq!(h.drive.files().len(), items_before, "the item count stays flat");
    assert_eq!(h.drive.file(&original).expect("file").content.as_ref(), b"second version");
}

#[tokio::test]
async fn a_stale_record_for_an_overwritten_object_is_replaced_not_trusted() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"first");
    h.pass().await;
    let original = drive_file_id(h.store.status(BUCKET, "a.txt"));

    h.store.overwrite_keeping_status(BUCKET, "a.txt", b"second");
    let report = h.pass().await;

    assert_eq!((report.uploaded, report.up_to_date), (1, 0), "the recorded ETag no longer matches");
    assert_eq!(drive_file_id(h.store.status(BUCKET, "a.txt")), original);
    assert_eq!(h.drive.file(&original).expect("file").content.as_ref(), b"second");
}

#[tokio::test]
async fn a_crash_between_upload_and_stamp_does_not_duplicate_the_file() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.store.fail_next_stamps(1);

    let first = h.pass().await;
    assert_eq!((first.uploaded, first.failed), (0, 1));
    assert_eq!(h.store.status(BUCKET, "a.txt"), StatusRead::Missing);
    assert_eq!(h.live_files().len(), 1, "the orphan was uploaded");
    let orphan = h.live_files()[0].id.clone();

    let second = h.pass().await;

    assert_eq!(second.uploaded, 1);
    assert_eq!(h.live_files().len(), 1, "the orphan is reused, not duplicated");
    assert_eq!(drive_file_id(h.store.status(BUCKET, "a.txt")), orphan);
}

#[tokio::test]
async fn delete_markers_and_sse_c_objects_are_skipped() {
    let h = harness().await;
    h.store.put(BUCKET, "gone", b"x");
    h.store.edit(BUCKET, "gone", |object| object.delete_marker = true);
    h.store.put(BUCKET, "secret", b"x");
    h.store.edit(BUCKET, "secret", |object| object.ssec = true);

    let report = h.pass().await;

    assert_eq!((report.skipped_delete_marker, report.skipped_ssec, report.uploaded), (1, 1, 0));
    assert!(h.content_files().is_empty());
    assert_eq!(h.store.status(BUCKET, "secret"), StatusRead::Missing);
    assert_eq!(h.service.snapshot().skipped_ssec, 1);
}

#[tokio::test]
async fn a_transitioned_object_drops_its_drive_copy_and_keeps_a_tier_link() {
    let h = harness().await;
    h.store.put(BUCKET, "cold.bin", b"payload");
    h.pass().await;
    let copy = drive_file_id(h.store.status(BUCKET, "cold.bin"));

    h.store.edit(BUCKET, "cold.bin", |object| object.transitioned = true);
    let report = h.pass().await;

    assert_eq!((report.tier_linked, report.uploaded), (1, 0));
    assert!(
        h.drive.file(&copy).expect("file still exists in the trash").trashed,
        "one copy: the Drive copy is trashed"
    );
    match h.store.status(BUCKET, "cold.bin") {
        StatusRead::Valid(status) => assert_eq!(status.location, Location::Tier),
        other => panic!("expected a tier link, got {other:?}"),
    }
    h.drive.clear_journal();
    let again = h.pass().await;
    assert_eq!((again.up_to_date, again.tier_linked), (1, 0));
    assert!(h.drive.journal().is_empty());
}

#[tokio::test]
async fn an_object_transitioned_before_its_first_backup_is_linked_without_an_upload() {
    let h = harness().await;
    h.store.put(BUCKET, "cold.bin", b"payload");
    h.store.edit(BUCKET, "cold.bin", |object| object.transitioned = true);

    let report = h.pass().await;

    assert_eq!((report.tier_linked, report.uploaded), (1, 0));
    assert!(h.content_files().is_empty());
}

#[tokio::test]
async fn a_recorded_file_id_that_is_not_our_backup_copy_is_never_trashed() {
    let h = harness().await;
    h.store.put(BUCKET, "cold.bin", b"payload");
    // Someone else's file whose id ends up in (untrusted) object metadata.
    let foreign = h.drive.seed_file(h.drive.drive_id(), "precious.txt", b"keep me");
    let value = crate::status::BackupStatus {
        location: Location::Drive(foreign.clone()),
        etag: h.store.object(BUCKET, "cold.bin").etag,
        unix_ts: 1,
    }
    .encode()
    .expect("encode status");
    h.store
        .edit(BUCKET, "cold.bin", |object| object.metadata.extend(crate::status::stamp_metadata(&value)));
    h.store.edit(BUCKET, "cold.bin", |object| object.transitioned = true);

    let report = h.pass().await;

    assert_eq!(report.tier_linked, 1);
    assert!(!h.drive.file(&foreign).expect("foreign file").trashed);
}

#[tokio::test]
async fn an_object_overwritten_during_the_upload_is_not_stamped_and_is_retried() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"old content");
    h.store.overwrite_after_next_open(BUCKET, "a.txt", b"new content");

    let first = h.pass().await;

    assert_eq!((first.superseded, first.uploaded), (1, 0));
    assert_eq!(h.store.status(BUCKET, "a.txt"), StatusRead::Missing);

    let second = h.pass().await;
    assert_eq!(second.uploaded, 1);
    assert_eq!(h.live_files().len(), 1, "the in-flight copy is updated, not duplicated");
    let id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    assert_eq!(h.drive.file(&id).expect("file").content.as_ref(), b"new content");
}

#[tokio::test]
async fn an_overwrite_between_the_last_check_and_the_stamp_is_refused_by_the_store() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"old content");
    h.store.overwrite_before_next_stamp(BUCKET, "a.txt", b"new content");

    let first = h.pass().await;

    assert_eq!((first.superseded, first.uploaded, first.failed), (1, 0, 0), "{first:?}");
    assert_eq!(
        h.store.status(BUCKET, "a.txt"),
        StatusRead::Missing,
        "the stale record must not be stamped on the new content"
    );

    let second = h.pass().await;
    assert_eq!(second.uploaded, 1);
    let id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    assert_eq!(h.drive.file(&id).expect("file").content.as_ref(), b"new content");
}

/// A tier file as the Drive tier backend writes it, owned by the transition of `key`.
async fn seed_tier_file(h: &Harness, key: &str, kind: &str) -> String {
    let meta = rustfs_gdrive_client::FileMetadata {
        app_properties: std::collections::BTreeMap::from([
            ("rfs_kind".to_string(), kind.to_string()),
            ("rfs_kh".to_string(), key_hash(key)),
            ("rfs_b".to_string(), BUCKET.to_string()),
        ]),
        ..Default::default()
    };
    let client = h.drive.client().expect("drive client");
    client
        .upload(h.drive.drive_id(), "tier-object", 7, std::io::Cursor::new(b"payload".to_vec()), &meta)
        .await
        .expect("seed the tier file")
        .id
}

#[tokio::test]
async fn a_transitioned_object_keeps_its_restore_metadata_on_the_tier_file() {
    let h = harness().await;
    h.store.put(BUCKET, "cold.bin", b"payload");
    let tier_file = seed_tier_file(&h, "cold.bin", "tier").await;
    h.store.edit(BUCKET, "cold.bin", |object| {
        object.transitioned = true;
        object.tier_remote_version = Some(tier_file.clone());
    });

    let report = h.pass().await;

    assert_eq!((report.tier_linked, report.uploaded), (1, 0));
    let stored = h.drive.file(&tier_file).expect("the tier file is untouched");
    assert!(!stored.trashed);
    assert_eq!(stored.content.as_ref(), b"payload", "the transitioned data is not rewritten");
    let meta = decode_blob(&stored.properties).expect("restore metadata is on the tier file");
    let object = h.store.object(BUCKET, "cold.bin");
    assert_eq!(
        (meta.key.as_str(), meta.bucket.as_str(), meta.etag.as_str()),
        ("cold.bin", BUCKET, object.etag.as_str())
    );
    assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
    assert_eq!(meta.user_metadata.get("x-amz-meta-origin").map(String::as_str), Some("test"));
    assert_eq!(stored.app_properties.get("rfs_kind").map(String::as_str), Some("tier"));
    assert!(h.content_files().iter().all(|file| file.id == tier_file), "no backup copy is created");
}

#[tokio::test]
async fn a_tier_pointer_that_is_not_this_keys_tier_file_is_left_alone() {
    let h = harness().await;
    for (name, file_id) in [
        ("other-kind.bin", seed_tier_file(&h, "other-kind.bin", "backup").await),
        ("wrong-key.bin", seed_tier_file(&h, "someone-else.bin", "tier").await),
        ("gone.bin", "no-such-file".to_string()),
        ("s3-tier.bin", "7c1a0d5e-0e8b-4a52-9f64-8f0f2f5a9b11".to_string()),
    ] {
        h.store.put(BUCKET, name, b"payload");
        h.store.edit(BUCKET, name, |object| {
            object.transitioned = true;
            object.tier_remote_version = Some(file_id.clone());
        });
    }

    let report = h.pass().await;

    assert_eq!((report.tier_linked, report.failed), (4, 0), "{report:?}");
    for file in h.content_files() {
        assert!(
            file.properties.is_empty(),
            "no metadata is written to a file that is not the key's tier copy"
        );
        assert!(!file.trashed);
    }
}

#[tokio::test]
async fn an_orphan_backup_copy_of_a_transitioned_object_is_trashed() {
    let h = harness().await;
    h.store.put(BUCKET, "cold.bin", b"payload");
    // The upload landed but the node died before stamping; the object transitioned before the next pass.
    h.store.fail_next_stamps(1);
    h.pass().await;
    assert_eq!(h.store.status(BUCKET, "cold.bin"), StatusRead::Missing);
    let orphan = h.live_files().pop().expect("the orphaned upload").id;
    h.store.edit(BUCKET, "cold.bin", |object| object.transitioned = true);

    let report = h.pass().await;

    assert_eq!(report.tier_linked, 1);
    assert!(
        h.drive.file(&orphan).expect("orphan in the trash").trashed,
        "one copy: the orphan is dropped"
    );
}

#[tokio::test]
async fn an_exhausted_budget_pauses_the_pass_and_keeps_the_cursor_at_the_last_finished_batch() {
    let h = harness_with(|config| {
        config.workers = 1; // batches of four
        config.max_daily_upload_bytes = 40;
    })
    .await;
    for n in 1..=6 {
        h.store.put(BUCKET, &format!("k{n}"), &[b'x'; 10]);
    }

    let report = h.pass().await;

    assert_eq!(report.uploaded, 4);
    assert!(matches!(report.end, CycleEnd::Paused { .. }), "got {:?}", report.end);
    assert_eq!(h.store.cursor(BUCKET), Some(b"v1\nk4".to_vec()));
    assert_eq!(h.store.status(BUCKET, "k5"), StatusRead::Missing);
}

#[tokio::test]
async fn a_pass_resumes_after_the_saved_cursor_and_clears_it_at_the_end() {
    let h = harness().await;
    for key in ["a", "b", "c"] {
        h.store.put(BUCKET, key, b"x");
    }
    h.store.set_cursor(BUCKET, b"v1\nb".to_vec());

    let report = h.pass().await;

    assert_eq!((report.scanned, report.uploaded), (1, 1));
    assert_eq!(
        h.store.status(BUCKET, "a"),
        StatusRead::Missing,
        "before the cursor: left for the next full walk"
    );
    assert!(matches!(h.store.status(BUCKET, "c"), StatusRead::Valid(_)));
    assert_eq!(h.store.cursor(BUCKET), None, "a finished walk clears the cursor");
}

#[tokio::test]
async fn an_undecodable_cursor_restarts_the_bucket() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    h.store.set_cursor(BUCKET, b"garbage".to_vec());

    let report = h.pass().await;

    assert_eq!(report.uploaded, 1);
}

#[tokio::test]
async fn drive_refusing_the_daily_cap_pauses_uploads() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    h.store.put(BUCKET, "b", b"x");
    h.drive.inject(Fault::new(
        FakeOp::UploadSimple,
        10,
        FaultKind::Status {
            status: 403,
            reason: "dailyLimitExceeded",
        },
    ));

    let report = h.pass().await;

    // Nothing older is known to this process, so the pause is the whole 24 hour window.
    let CycleEnd::Paused { retry_after } = report.end else {
        panic!("expected a pause, got {:?}", report.end);
    };
    let day = Duration::from_secs(24 * 60 * 60);
    assert!(retry_after <= day && retry_after > day - Duration::from_secs(60), "{retry_after:?}");
    assert_eq!(report.failed, 0, "a daily-limit refusal is a pause, not a failure");
    assert!(h.content_files().is_empty());
}

#[tokio::test]
async fn the_item_limit_stops_the_pass_and_raises_the_critical_flag() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    h.store.put(BUCKET, "b", b"x");
    // The drive root and the three folders already count; one more file fits.
    h.drive.set_item_limit(Some(5));

    let report = h.pass().await;

    assert_eq!(report.end, CycleEnd::ItemLimit);
    assert_eq!(report.uploaded, 1);
    assert!(h.service.snapshot().item_limit_reached);
}

#[tokio::test]
async fn rejected_credentials_abort_the_pass_instead_of_failing_every_object() {
    let h = harness().await;
    for n in 0..5 {
        h.store.put(BUCKET, &format!("k{n}"), b"x");
    }
    h.drive.require_token("some-other-token");

    let report = h.pass().await;

    assert_eq!(report.end, CycleEnd::Aborted { class: "auth" });
    assert_eq!(report.uploaded, 0);
    assert!(h.store.cursor(BUCKET).is_none(), "the cursor must not move past work that never ran");
}

#[tokio::test]
async fn only_selected_buckets_are_backed_up() {
    let h = harness_with(|config| {
        config.buckets = BucketSelector::parse("photos").expect("selector");
    })
    .await;
    h.store.put("photos", "a", b"x");
    h.store.put("videos", "b", b"x");

    let report = h.pass().await;

    assert_eq!((report.buckets, report.uploaded), (1, 1));
    assert_eq!(h.store.status("videos", "b"), StatusRead::Missing);
}

#[tokio::test]
async fn an_object_whose_metadata_cannot_fit_fails_alone() {
    let h = harness().await;
    h.store.put(BUCKET, "big", b"x");
    h.store.edit(BUCKET, "big", |object| {
        for i in 0..200u64 {
            object
                .user_metadata
                .insert(format!("x-amz-meta-field{i:03}"), format!("{:x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        }
    });
    h.store.put(BUCKET, "small", b"x");

    let report = h.pass().await;

    assert_eq!((report.failed, report.uploaded), (1, 1));
    assert_eq!(h.store.status(BUCKET, "big"), StatusRead::Missing);
    assert!(matches!(h.store.status(BUCKET, "small"), StatusRead::Valid(_)));
}

#[tokio::test]
async fn a_node_without_the_leader_lock_does_nothing() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    h.store.hold_leadership();

    let report = h.pass().await;

    assert_eq!(report.end, CycleEnd::NotLeader);
    assert!(h.drive.journal().is_empty());
    assert_eq!(h.store.status(BUCKET, "a"), StatusRead::Missing);
}

#[tokio::test]
async fn a_lost_lease_stops_the_pass_before_any_upload() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    h.store.lose_lease();

    let report = h.pass().await;

    assert_eq!(report.end, CycleEnd::LeaseLost);
    assert_eq!(report.uploaded, 0);
    assert!(h.drive.journal().is_empty(), "a fenced node must not touch Drive");
    assert_eq!(h.store.status(BUCKET, "a"), StatusRead::Missing);
}

#[tokio::test]
async fn the_service_loop_backs_up_until_cancelled() {
    let h = harness().await;
    h.store.put(BUCKET, "a", b"x");
    let Harness {
        drive,
        store,
        service,
        cancel,
    } = h;
    let service = Arc::new(service);
    let handle = service.clone().spawn(cancel.clone());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while service.snapshot().uploaded < 1 {
        assert!(tokio::time::Instant::now() < deadline, "the loop never uploaded");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A later pass sees the object as current and a new object is picked up.
    store.put(BUCKET, "b", b"y");
    while service.snapshot().uploaded < 2 {
        assert!(tokio::time::Instant::now() < deadline, "the loop never saw the new object");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    handle.await.expect("the service task ends cleanly");
    assert_eq!(drive.files().iter().filter(|f| f.mime_type != FOLDER_MIME_TYPE).count(), 2);
}

fn hint(key: &str) -> Hint {
    Hint {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
    }
}

impl Harness {
    fn deleted_mark(&self, file_id: &str) -> Option<String> {
        self.drive
            .file(file_id)
            .expect("the file exists")
            .app_properties
            .get(PROP_DELETED_AT)
            .cloned()
    }

    async fn gc(&self) -> crate::gc::GcReport {
        self.service
            .gc_once(&self.cancel)
            .await
            .expect("run a delete sweep")
            .expect("this node leads")
    }

    /// Pretend the copy was marked `unix_ts` (seconds), e.g. long ago.
    async fn backdate_mark(&self, file_id: &str, unix_ts: u64) {
        let update = PropertyUpdate {
            app_properties: [(PROP_DELETED_AT.to_string(), Some(unix_ts.to_string()))].into(),
            properties: Default::default(),
        };
        self.drive
            .client()
            .expect("build drive client")
            .update_properties(file_id, &update)
            .await
            .expect("backdate the mark");
    }
}

#[tokio::test]
async fn a_hint_backs_up_the_key_without_waiting_for_a_pass() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");

    h.service.handle_hint(&hint("a.txt")).await;

    let file_id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    assert_eq!(h.drive.file(&file_id).expect("recorded file").content.as_ref(), b"alpha");
    let stats = h.service.snapshot();
    assert_eq!((stats.uploaded, stats.hints_handled, stats.cycles), (1, 1, 0));
}

#[tokio::test]
async fn a_hint_for_an_unchanged_key_writes_nothing_to_drive() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    h.drive.clear_journal();

    h.service.handle_hint(&hint("a.txt")).await;

    assert!(
        h.drive.journal().iter().all(|entry| entry.method == "GET"),
        "an up-to-date key causes no Drive write: {:?}",
        h.drive.journal()
    );
    assert_eq!(h.service.snapshot().up_to_date, 1);
}

#[tokio::test]
async fn concurrent_hints_for_one_key_upload_it_once() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");

    let hints = [hint("a.txt"), hint("a.txt"), hint("a.txt")];
    tokio::join!(
        h.service.handle_hint(&hints[0]),
        h.service.handle_hint(&hints[1]),
        h.service.handle_hint(&hints[2]),
    );
    let report = h.pass().await;

    assert_eq!(h.content_files().len(), 1, "no duplicate Drive file");
    assert_eq!((report.uploaded, report.up_to_date), (0, 1));
}

#[tokio::test]
async fn a_delete_hint_marks_the_copy_and_keeps_it() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    let file_id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    h.store.remove(BUCKET, "a.txt");

    h.service.handle_hint(&hint("a.txt")).await;

    assert!(h.deleted_mark(&file_id).is_some(), "the retention clock started");
    assert!(!h.drive.file(&file_id).expect("copy still exists").trashed);
    assert_eq!(h.service.snapshot().marked_deleted, 1);

    // A second hint keeps the original mark rather than restarting the clock.
    h.backdate_mark(&file_id, 42).await;
    h.service.handle_hint(&hint("a.txt")).await;
    assert_eq!(h.deleted_mark(&file_id).as_deref(), Some("42"));
}

#[tokio::test]
async fn a_delete_hint_for_a_key_that_was_never_backed_up_is_harmless() {
    let h = harness().await;
    h.store.put(BUCKET, "other", b"x");

    h.service.handle_hint(&hint("never-existed")).await;

    assert_eq!(h.service.snapshot().failed, 0);
    assert!(h.content_files().is_empty());
}

#[tokio::test]
async fn the_sweep_trashes_a_copy_only_after_the_retention() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    let file_id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    h.store.remove(BUCKET, "a.txt");
    h.service.handle_hint(&hint("a.txt")).await;

    let early = h.gc().await;
    assert_eq!((early.trashed, early.end), (0, CycleEnd::Completed));
    assert!(!h.drive.file(&file_id).expect("copy").trashed, "within the retention the copy stays");

    h.backdate_mark(&file_id, 1).await;
    let late = h.gc().await;
    assert_eq!(late.trashed, 1);
    assert!(h.drive.file(&file_id).expect("copy").trashed);
    assert!(!h.store.leader_held(), "the lease is released when the sweep ends");
}

#[tokio::test]
async fn the_sweep_finds_deletes_that_no_hint_reported() {
    let h = harness().await;
    h.store.put(BUCKET, "keep", b"1");
    h.store.put(BUCKET, "gone", b"2");
    h.pass().await;
    let gone = drive_file_id(h.store.status(BUCKET, "gone"));
    let keep = drive_file_id(h.store.status(BUCKET, "keep"));
    h.store.remove(BUCKET, "gone");

    let report = h.gc().await;

    assert_eq!((report.scanned, report.marked, report.trashed), (2, 1, 0));
    assert!(h.deleted_mark(&gone).is_some());
    assert!(h.deleted_mark(&keep).is_none());
}

#[tokio::test]
async fn a_key_that_exists_again_loses_its_mark_in_the_sweep() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    let file_id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    h.store.remove(BUCKET, "a.txt");
    h.service.handle_hint(&hint("a.txt")).await;
    h.backdate_mark(&file_id, 1).await;
    h.store.put(BUCKET, "a.txt", b"alpha again");

    let report = h.gc().await;

    assert_eq!((report.cleared, report.trashed), (1, 0));
    assert!(h.deleted_mark(&file_id).is_none());
    assert!(!h.drive.file(&file_id).expect("copy").trashed, "a live key's copy is never trashed");
}

#[tokio::test]
async fn re_creating_a_deleted_key_updates_the_copy_and_clears_the_mark() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    let file_id = drive_file_id(h.store.status(BUCKET, "a.txt"));
    h.store.remove(BUCKET, "a.txt");
    h.service.handle_hint(&hint("a.txt")).await;
    assert!(h.deleted_mark(&file_id).is_some());

    h.store.put(BUCKET, "a.txt", b"second life");
    h.service.handle_hint(&hint("a.txt")).await;

    assert_eq!(h.content_files().len(), 1, "the same Drive file is reused");
    let file = h.drive.file(&file_id).expect("copy");
    assert_eq!(file.content.as_ref(), b"second life");
    assert!(!file.app_properties.contains_key(PROP_DELETED_AT));
}

#[tokio::test]
async fn the_sweep_leaves_files_it_did_not_create_alone() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    let folder = h
        .drive
        .file(&drive_file_id(h.store.status(BUCKET, "a.txt")))
        .expect("copy")
        .parents[0]
        .clone();
    let stray = h.drive.seed_file(&folder, "notes.txt", b"not ours");

    let report = h.gc().await;

    assert_eq!((report.scanned, report.marked, report.trashed), (1, 0, 0));
    let stray = h.drive.file(&stray).expect("stray file");
    assert!(!stray.trashed && !stray.app_properties.contains_key(PROP_DELETED_AT));
}

#[tokio::test]
async fn a_node_without_the_leader_lock_does_not_sweep() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    h.store.hold_leadership();
    h.drive.clear_journal();

    let report = h.service.gc_once(&h.cancel).await.expect("sweep call");

    assert!(report.is_none());
    assert!(h.drive.journal().is_empty(), "a node that does not lead must not touch Drive");
}

#[tokio::test]
async fn a_lost_lease_stops_the_sweep_before_any_change() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.pass().await;
    h.store.remove(BUCKET, "a.txt");
    h.store.lose_lease();

    let report = h.gc().await;

    assert_eq!(report.end, CycleEnd::LeaseLost);
    assert_eq!(h.service.snapshot().marked_deleted, 0);
}

#[tokio::test]
async fn a_full_hint_queue_drops_hints_and_never_fails_the_caller() {
    let h = harness().await;
    let sender = h.service.hint_sender();

    // The consumer is not running, so the queue fills; every call must still return at once.
    let overflow = 25;
    let queued = (0..HINT_QUEUE_CAPACITY + overflow)
        .filter(|i| sender.notify(BUCKET, &format!("k{i}")))
        .count();

    assert_eq!(queued, HINT_QUEUE_CAPACITY);
    let stats = h.service.snapshot();
    assert_eq!(stats.hints_queued, u64::try_from(HINT_QUEUE_CAPACITY).expect("capacity fits"));
    assert_eq!(stats.hints_dropped, u64::try_from(overflow).expect("overflow fits"));
}

#[tokio::test]
async fn the_running_service_backs_up_a_hinted_key_long_before_the_next_pass() {
    let h = harness_with(|config| config.reconcile_interval = Duration::from_secs(3600)).await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    let Harness {
        drive,
        store,
        service,
        cancel,
    } = h;
    // The first pass is an hour away, so only the fast path can do the upload.
    let service = Arc::new(service.with_startup_delay(Duration::from_secs(3600)));
    let sender = service.hint_sender();
    let handle = service.clone().spawn(cancel.clone());

    assert!(sender.notify(BUCKET, "a.txt"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while service.snapshot().uploaded < 1 {
        assert!(tokio::time::Instant::now() < deadline, "the fast path never uploaded");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    handle.await.expect("the service task ends cleanly");
    assert_eq!(service.snapshot().cycles, 0, "no reconcile pass ran");
    assert!(matches!(store.status(BUCKET, "a.txt"), StatusRead::Valid(_)));
    assert_eq!(drive.files().iter().filter(|f| f.mime_type != FOLDER_MIME_TYPE).count(), 1);
}

#[tokio::test]
async fn a_pause_stops_the_pass_before_any_upload_and_a_resume_finishes_the_work() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");

    h.service.set_paused(true).await.expect("persist the pause");
    let paused = h.pass().await;

    assert_eq!((paused.end, paused.uploaded), (CycleEnd::OperatorPaused, 0));
    assert!(h.live_files().is_empty(), "nothing is uploaded while paused");
    assert!(h.store.cursor(BUCKET).is_none(), "the cursor must not move past work that never ran");
    assert_eq!(h.store.cursor("_control"), Some(b"v1\npaused".to_vec()));

    h.service.set_paused(false).await.expect("persist the resume");
    let resumed = h.pass().await;

    assert_eq!((resumed.end, resumed.uploaded), (CycleEnd::Completed, 1));
    assert_eq!(h.store.cursor("_control"), Some(b"v1\nrunning".to_vec()));
}

#[tokio::test]
async fn a_pause_set_through_the_store_reaches_this_node_and_garbage_changes_nothing() {
    let h = harness().await;
    assert!(!h.service.is_paused());

    h.store.set_cursor("_control", b"v1\npaused".to_vec());
    h.service.refresh_control().await;
    assert!(h.service.is_paused(), "another node's pause is adopted");

    h.store.set_cursor("_control", b"v9\nrunning".to_vec());
    h.service.refresh_control().await;
    assert!(h.service.is_paused(), "an unrecognised record keeps the state");

    h.store.set_cursor("_control", b"v1\nrunning".to_vec());
    h.service.refresh_control().await;
    assert!(!h.service.is_paused(), "another node's resume is adopted");
}

#[tokio::test]
async fn a_paused_fast_path_leaves_the_key_to_the_reconcile_pass() {
    let h = harness().await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.service.set_paused(true).await.expect("persist the pause");

    h.service.handle_hint(&hint("a.txt")).await;

    assert!(h.live_files().is_empty());
    assert_eq!(h.service.snapshot().uploaded, 0);
}

#[tokio::test]
async fn a_reconcile_request_is_refused_while_paused_and_runs_a_pass_otherwise() {
    let h = harness_with(|config| config.reconcile_interval = Duration::from_secs(3600)).await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    let Harness {
        drive,
        store,
        service,
        cancel,
    } = h;
    // The first scheduled pass is an hour away, so only the request can trigger one.
    let service = Arc::new(service.with_startup_delay(Duration::from_secs(3600)));
    service.set_paused(true).await.expect("persist the pause");
    assert!(!service.request_reconcile(), "a paused backup refuses the request");
    let handle = service.clone().spawn(cancel.clone());

    service.set_paused(false).await.expect("persist the resume");
    assert!(service.request_reconcile());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while service.snapshot().uploaded < 1 {
        assert!(tokio::time::Instant::now() < deadline, "the requested pass never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    handle.await.expect("the service task ends cleanly");
    assert!(matches!(store.status(BUCKET, "a.txt"), StatusRead::Valid(_)));
    assert_eq!(drive.files().iter().filter(|f| f.mime_type != FOLDER_MIME_TYPE).count(), 1);
}

#[tokio::test]
async fn the_report_counts_uploads_failures_skips_and_the_budget() {
    let h = harness_with(|config| config.max_daily_upload_bytes = 1_000).await;
    h.store.put(BUCKET, "a.txt", b"alpha");
    h.store.put(BUCKET, "b.txt", b"bravo");
    h.store.fail_next_stamps(1);

    let before = h.service.report();
    assert_eq!((before.last_reconcile.clone(), before.lag_seconds), (None, None));
    assert_eq!((before.budget.limit_bytes, before.budget.remaining_bytes), (1_000, 1_000));

    h.pass().await;
    let report = h.service.report();

    assert_eq!((report.uploaded_objects, report.uploaded_bytes), (1, 5));
    assert_eq!(report.failures.get("store"), Some(&1), "{:?}", report.failures);
    assert_eq!(report.budget.remaining_bytes, 990, "both uploads reserved their bytes");
    assert_eq!(report.pending, 0);
    assert_eq!(report.cycles, 1);
    assert_eq!(report.last_reconcile.as_ref().map(|last| last.result.as_str()), Some("completed"));
    assert_eq!(
        report.skipped.keys().map(String::as_str).collect::<Vec<_>>(),
        ["delete_marker", "ssec", "superseded"]
    );
    assert!(report.last_completed_reconcile_unix.is_some() && report.lag_seconds.is_some());
    assert!(!report.paused && !report.item_limit_reached);

    let json = serde_json::to_string(&report).expect("the report serializes");
    assert!(!json.contains("a.txt"), "object keys never appear in the report");
}

#[tokio::test]
async fn a_running_service_adopts_a_pause_set_through_another_node() {
    let h = harness_with(|config| config.reconcile_interval = Duration::from_secs(3600)).await;
    let Harness {
        drive: _drive,
        store,
        service,
        cancel,
    } = h;
    let service = Arc::new(
        service
            .with_startup_delay(Duration::from_secs(3600))
            .with_control_poll(Duration::from_millis(20)),
    );
    let handle = service.clone().spawn(cancel.clone());

    store.set_cursor("_control", b"v1\npaused".to_vec());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !service.is_paused() {
        assert!(tokio::time::Instant::now() < deadline, "the pause never reached the running service");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    store.set_cursor("_control", b"v1\nrunning".to_vec());
    while service.is_paused() {
        assert!(tokio::time::Instant::now() < deadline, "the resume never reached the running service");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    handle.await.expect("the service task ends cleanly");
}

mod restore {
    use super::*;
    use crate::fake_store::FakeStore;
    use crate::restore::{RestoreCancel, RestoreError, RestoreRequest, RestoreState, RestoreStatus};
    use std::collections::BTreeMap;

    fn request(bucket: &str) -> RestoreRequest {
        RestoreRequest {
            bucket: bucket.to_string(),
            prefix: None,
            target_bucket: None,
            overwrite: false,
            source_deployment_id: None,
        }
    }

    /// Wipe `bucket`: every object goes, the (empty) bucket stays.
    fn wipe(h: &Harness, bucket: &str) {
        for key in h.store.keys(bucket) {
            h.store.remove(bucket, &key);
        }
    }

    async fn restore(service: &BackupService<FakeStore>, request: &RestoreRequest) -> RestoreStatus {
        service.start_restore(request).await.expect("start the restore");
        wait_for_end(service).await
    }

    async fn wait_for_end(service: &BackupService<FakeStore>) -> RestoreStatus {
        for _ in 0..1000 {
            let status = service.restore_status().await;
            if status.state != RestoreState::Running {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the restore did not finish");
    }

    async fn backed_up(objects: &[(&str, &[u8])]) -> Harness {
        let h = harness().await;
        for (key, body) in objects {
            h.store.put(BUCKET, key, body);
        }
        h.store.put("archive", "keep.txt", b"unrelated");
        assert_eq!(h.pass().await.failed, 0);
        h
    }

    #[tokio::test]
    async fn a_wiped_bucket_comes_back_with_its_bytes_and_metadata() {
        let h = harness().await;
        for (key, body) in [
            ("a.txt", &b"alpha"[..]),
            ("dir/b.txt", b"bravo bravo"),
            ("dir/sub/empty", b""),
        ] {
            h.store.put(BUCKET, key, body);
        }
        h.store.put("archive", "keep.txt", b"unrelated");
        h.store.edit(BUCKET, "a.txt", |object| {
            object.content_type = Some("image/png".to_string());
            object.user_metadata.insert("x-amz-meta-owner".to_string(), "ada".to_string());
        });
        assert_eq!(h.pass().await.failed, 0);
        let before: BTreeMap<String, _> = ["a.txt", "dir/b.txt", "dir/sub/empty"]
            .into_iter()
            .map(|key| (key.to_string(), h.store.object(BUCKET, key)))
            .collect();
        wipe(&h, BUCKET);

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!(status.state, RestoreState::Completed, "{status:?}");
        assert_eq!(status.result.as_deref(), Some("completed"));
        assert_eq!((status.scanned, status.restored, status.failed), (3, 3, 0), "{status:?}");
        assert_eq!(status.bytes_restored, 16);
        for (key, original) in &before {
            let restored = h.store.object(BUCKET, key);
            assert_eq!(restored.body, original.body, "bytes of {key}");
            assert_eq!(restored.content_type, original.content_type, "content type of {key}");
            assert_eq!(restored.user_metadata, original.user_metadata, "user metadata of {key}");
        }
        assert_eq!(h.store.object("archive", "keep.txt").body, b"unrelated", "other buckets are not touched");
        assert!(!h.store.leader_held(), "the lease is released when the restore ends");
    }

    #[tokio::test]
    async fn the_end_state_is_kept_in_the_store_for_every_node() {
        let h = backed_up(&[("a.txt", b"alpha")]).await;
        assert_eq!(h.service.restore_status().await.state, RestoreState::Idle);
        wipe(&h, BUCKET);
        let finished = restore(&h.service, &request(BUCKET)).await;

        let record = h.store.cursor("_restore").expect("the job record is stored");
        assert!(record.starts_with(b"v1\n"));
        let json = String::from_utf8(record).expect("the record is text");
        assert!(json.contains("\"state\":\"completed\""), "{json}");
        assert!(!json.contains("a.txt"), "object keys never appear in the record");

        // A node that never ran the job reads the same end state from the store.
        let other = BackupService::with_client(&config(&h.drive), h.store.clone(), h.drive.client().expect("client"));
        assert_eq!(other.restore_status().await, finished);
    }

    #[tokio::test]
    async fn existing_objects_are_kept_unless_overwrite_is_asked_for() {
        let h = backed_up(&[("a.txt", b"alpha"), ("b.txt", b"bravo")]).await;
        h.store.overwrite(BUCKET, "a.txt", b"newer local content");

        let kept = restore(&h.service, &request(BUCKET)).await;
        assert_eq!((kept.restored, kept.skipped_existing), (0, 2), "{kept:?}");
        assert_eq!(h.store.object(BUCKET, "a.txt").body, b"newer local content");

        let replaced = restore(
            &h.service,
            &RestoreRequest {
                overwrite: true,
                ..request(BUCKET)
            },
        )
        .await;
        assert_eq!((replaced.restored, replaced.skipped_existing), (2, 0), "{replaced:?}");
        assert_eq!(h.store.object(BUCKET, "a.txt").body, b"alpha");
    }

    #[tokio::test]
    async fn a_prefix_and_a_target_bucket_narrow_and_redirect_the_restore() {
        let h = backed_up(&[("logs/1", b"one"), ("logs/2", b"two"), ("data/3", b"three")]).await;

        let status = restore(
            &h.service,
            &RestoreRequest {
                prefix: Some("logs/".to_string()),
                target_bucket: Some("archive".to_string()),
                ..request(BUCKET)
            },
        )
        .await;

        assert_eq!((status.scanned, status.restored), (2, 2), "{status:?}");
        assert_eq!(h.store.object("archive", "logs/2").body, b"two");
        assert!(h.store.keys("archive").iter().all(|key| key != "data/3"));
        assert_eq!(h.store.keys(BUCKET).len(), 3, "the source bucket is untouched");
    }

    #[tokio::test]
    async fn a_missing_target_bucket_or_a_busy_leader_refuses_the_start_and_changes_nothing() {
        let h = backed_up(&[("a.txt", b"alpha")]).await;

        let missing = h
            .service
            .start_restore(&RestoreRequest {
                target_bucket: Some("no-such-bucket".to_string()),
                ..request(BUCKET)
            })
            .await
            .expect_err("the target must exist");
        assert!(matches!(missing, RestoreError::TargetBucketMissing), "{missing:?}");
        assert!(!h.store.leader_held(), "a refused start releases the lease");

        h.store.hold_leadership();
        let busy = h
            .service
            .start_restore(&request(BUCKET))
            .await
            .expect_err("another node leads");
        assert!(matches!(busy, RestoreError::NotLeader), "{busy:?}");

        let invalid = h.service.start_restore(&request("")).await.expect_err("bucket is required");
        assert!(matches!(invalid, RestoreError::InvalidRequest(_)), "{invalid:?}");
        assert_eq!(h.service.restore_status().await.state, RestoreState::Idle);
        assert!(h.store.cursor("_restore").is_none(), "nothing was recorded");
    }

    #[tokio::test]
    async fn a_stop_request_ends_the_running_restore_and_a_later_restore_continues_it() {
        let keys: Vec<String> = (0..24).map(|index| format!("k{index:02}.txt")).collect();
        let objects: Vec<(&str, &[u8])> = keys.iter().map(|key| (key.as_str(), &b"data"[..])).collect();
        let h = backed_up(&objects).await;
        wipe(&h, BUCKET);
        h.store.delay_puts(Duration::from_millis(150));

        assert_eq!(h.service.cancel_restore().await.expect("cancel"), RestoreCancel::NotRunning);
        h.service.start_restore(&request(BUCKET)).await.expect("start the restore");
        assert_eq!(h.service.cancel_restore().await.expect("cancel"), RestoreCancel::Requested);
        let stopped = wait_for_end(&h.service).await;

        assert_eq!(
            (stopped.state, stopped.result.as_deref()),
            (RestoreState::Cancelled, Some("cancelled")),
            "{stopped:?}"
        );
        assert!(stopped.restored < 24, "the restore stopped before it was done: {stopped:?}");
        assert!(!h.store.leader_held(), "the lease is released when the restore stops");
        assert!(h.store.cursor("_restore_cancel").is_none(), "the request is consumed");
        assert_eq!(h.service.restore_status().await, stopped);

        // The stop request does not outlive the job: the next restore runs to the end.
        h.store.delay_puts(Duration::ZERO);
        let finished = restore(&h.service, &request(BUCKET)).await;
        assert_eq!(finished.state, RestoreState::Completed, "{finished:?}");
        assert_eq!(h.store.keys(BUCKET).len(), 24);
    }

    #[tokio::test]
    async fn a_record_left_running_by_a_node_that_died_reads_as_interrupted() {
        let h = harness().await;
        let mut running = RestoreStatus::idle();
        running.state = RestoreState::Running;
        running.bucket = BUCKET.to_string();
        running.started_unix = 5;
        h.store.set_cursor("_restore", running.encode().expect("encode"));

        // The backup lock is free, so nobody is running the job.
        let seen = h.service.restore_status().await;
        assert_eq!(
            (seen.state, seen.result.as_deref()),
            (RestoreState::Failed, Some("interrupted")),
            "{seen:?}"
        );
        assert_eq!(h.service.cancel_restore().await.expect("cancel"), RestoreCancel::NotRunning);
        assert!(
            h.store.cursor("_restore_cancel").is_none(),
            "nothing is asked of a job that does not exist"
        );
        assert!(!h.store.leader_held(), "the check does not keep the lock");

        // While another node holds the lock the job is alive.
        h.store.hold_leadership();
        assert_eq!(h.service.restore_status().await.state, RestoreState::Running);
        assert_eq!(h.service.cancel_restore().await.expect("cancel"), RestoreCancel::Requested);
        assert!(h.store.cursor("_restore_cancel").is_some());

        // A new job clears the dead one's request before it starts.
        h.store.release_leadership();
        h.store.put(BUCKET, "x", b"x");
        restore(&h.service, &request(BUCKET)).await;
        assert!(h.store.cursor("_restore_cancel").is_none());
    }

    #[tokio::test]
    async fn one_object_that_cannot_be_written_does_not_stop_the_others() {
        let h = backed_up(&[("a.txt", b"alpha"), ("b.txt", b"bravo"), ("c.txt", b"charlie")]).await;
        wipe(&h, BUCKET);
        h.store.fail_next_puts(1);

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!(status.state, RestoreState::Completed, "{status:?}");
        assert_eq!((status.restored, status.failed), (2, 1), "{status:?}");
        assert_eq!(status.failures.get("store"), Some(&1));
        assert_eq!(h.store.keys(BUCKET).len(), 2);
    }

    #[tokio::test]
    async fn a_lost_lease_ends_the_restore_as_failed() {
        let h = backed_up(&[("a.txt", b"alpha"), ("b.txt", b"bravo")]).await;
        wipe(&h, BUCKET);
        h.store.lose_lease();

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!(
            (status.state, status.result.as_deref()),
            (RestoreState::Failed, Some("lease_lost")),
            "{status:?}"
        );
        assert_eq!(status.restored, 0, "nothing is written once the lease is gone");
    }

    #[tokio::test]
    async fn rejected_credentials_stop_the_restore_with_the_failure_class() {
        let h = backed_up(&[("a.txt", b"alpha")]).await;
        wipe(&h, BUCKET);
        h.drive.require_token("some-other-token");

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!(status.state, RestoreState::Failed, "{status:?}");
        assert_eq!(status.result.as_deref(), Some("auth"));
        assert_eq!(h.store.keys(BUCKET).len(), 0);
    }

    #[tokio::test]
    async fn a_backup_written_by_another_deployment_restores_on_a_rebuilt_cluster() {
        let h = backed_up(&[("a.txt", b"alpha")]).await;
        wipe(&h, BUCKET);
        let rebuilt = BackupService::with_client(
            &BackupConfig {
                deployment_id: "dep-rebuilt".to_string(),
                ..config(&h.drive)
            },
            h.store.clone(),
            h.drive.client().expect("client"),
        );

        let nothing = restore(&rebuilt, &request(BUCKET)).await;
        assert_eq!(
            (nothing.state, nothing.scanned),
            (RestoreState::Completed, 0),
            "its own deployment has no backup"
        );

        let status = restore(
            &rebuilt,
            &RestoreRequest {
                source_deployment_id: Some(DEPLOYMENT.to_string()),
                ..request(BUCKET)
            },
        )
        .await;
        assert_eq!((status.restored, status.failed), (1, 0), "{status:?}");
        assert_eq!(h.store.object(BUCKET, "a.txt").body, b"alpha");
    }

    /// A file the Drive tier backend wrote under `tier/<tier>/`, owned by the transition of `key`.
    async fn seed_tier_file_under_root(h: &Harness, key: &str, body: &[u8]) -> String {
        let client = h.drive.client().expect("drive client");
        let tier_root = client.ensure_folder(h.drive.drive_id(), "tier").await.expect("tier folder");
        let folder = client.ensure_folder(&tier_root, "COLD").await.expect("tier name folder");
        let meta = rustfs_gdrive_client::FileMetadata {
            app_properties: BTreeMap::from([
                ("rfs_kind".to_string(), "tier".to_string()),
                ("rfs_kh".to_string(), key_hash(key)),
                ("rfs_b".to_string(), BUCKET.to_string()),
            ]),
            ..Default::default()
        };
        client
            .upload(
                &folder,
                "0a1b2c",
                u64::try_from(body.len()).expect("size"),
                std::io::Cursor::new(body.to_vec()),
                &meta,
            )
            .await
            .expect("seed the tier file")
            .id
    }

    async fn transition(h: &Harness, key: &str, body: &[u8], stored: &[u8]) -> String {
        h.store.put(BUCKET, key, body);
        let file = seed_tier_file_under_root(h, key, stored).await;
        h.store.edit(BUCKET, key, |object| {
            object.transitioned = true;
            object.tier_remote_version = Some(file.clone());
        });
        file
    }

    #[tokio::test]
    async fn a_transitioned_object_is_restored_as_data_from_its_tier_file() {
        let h = harness().await;
        let file = transition(&h, "cold.bin", b"payload", b"payload").await;
        let report = h.pass().await;
        assert_eq!((report.tier_linked, report.failed), (1, 0));
        let linked = h.drive.file(&file).expect("tier file");
        assert_eq!(linked.app_properties.get("rfs_dep").map(String::as_str), Some(DEPLOYMENT));
        wipe(&h, BUCKET);

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!((status.restored, status.skipped_opaque, status.failed), (1, 0, 0), "{status:?}");
        let restored = h.store.object(BUCKET, "cold.bin");
        assert_eq!(restored.body, b"payload");
        assert_eq!(restored.content_type.as_deref(), Some("text/plain"));
        assert_eq!(restored.user_metadata.get("x-amz-meta-origin").map(String::as_str), Some("test"));
        assert!(!h.drive.file(&file).expect("tier file").trashed, "the tier file is left in place");
    }

    #[tokio::test]
    async fn tier_files_that_are_not_plain_data_or_not_ours_are_not_restored() {
        let h = harness().await;
        // Stored bytes longer than the plaintext: encrypted or compressed, only a stub can serve them.
        transition(&h, "sealed.bin", b"plaintext", b"ciphertext-with-a-tag").await;
        // Linked by another deployment sharing the drive.
        let foreign = transition(&h, "foreign.bin", b"payload", b"payload").await;
        assert_eq!(h.pass().await.tier_linked, 2);
        h.drive
            .client()
            .expect("client")
            .update_properties(
                &foreign,
                &PropertyUpdate {
                    app_properties: [("rfs_dep".to_string(), Some("someone-else".to_string()))].into(),
                    properties: BTreeMap::new(),
                },
            )
            .await
            .expect("re-attribute the file");
        wipe(&h, BUCKET);

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!((status.restored, status.skipped_opaque, status.failed), (0, 1, 0), "{status:?}");
        assert_eq!(h.store.keys(BUCKET).len(), 0);
    }

    /// Transition `key` again with new content and a later modification time, leaving the earlier
    /// tier file linked: the state a versioned bucket reaches when each version is tiered in turn.
    async fn transition_newer_version(h: &Harness, key: &str, body: &[u8], mod_time_unix: i64) -> String {
        let file = transition(h, key, body, body).await;
        h.store.edit(BUCKET, key, |object| object.mod_time_unix = mod_time_unix);
        file
    }

    #[tokio::test]
    async fn the_newest_of_several_tier_files_for_a_key_is_the_one_restored() {
        // Each listing order is tried, because Drive promises none and the oldest must never win by position.
        for newest_first in [true, false] {
            let h = harness().await;
            let (old, new) = if newest_first {
                let new = transition_newer_version(&h, "v.bin", b"version-2", 1_800_000_000).await;
                assert_eq!(h.pass().await.tier_linked, 1);
                let old = transition_newer_version(&h, "v.bin", b"version-1", 1_700_000_000).await;
                assert_eq!(h.pass().await.tier_linked, 1);
                (old, new)
            } else {
                let old = transition_newer_version(&h, "v.bin", b"version-1", 1_700_000_000).await;
                assert_eq!(h.pass().await.tier_linked, 1);
                let new = transition_newer_version(&h, "v.bin", b"version-2", 1_800_000_000).await;
                assert_eq!(h.pass().await.tier_linked, 1);
                (old, new)
            };
            for file in [&old, &new] {
                assert_eq!(
                    h.drive
                        .file(file)
                        .expect("tier file")
                        .app_properties
                        .get("rfs_dep")
                        .map(String::as_str),
                    Some(DEPLOYMENT)
                );
            }
            wipe(&h, BUCKET);

            let status = restore(&h.service, &request(BUCKET)).await;

            assert_eq!((status.restored, status.skipped_duplicate, status.failed), (1, 1, 0), "{status:?}");
            assert_eq!(h.store.restored_writes().len(), 1);
            assert_eq!(h.store.object(BUCKET, "v.bin").body, b"version-2", "newest first: {newest_first}");
        }
    }

    #[tokio::test]
    async fn an_older_tier_file_is_not_restored_when_the_newest_is_skipped() {
        let h = harness().await;
        transition_newer_version(&h, "v.bin", b"version-1", 1_700_000_000).await;
        assert_eq!(h.pass().await.tier_linked, 1);
        // The newer version's stored bytes are longer than its plaintext (encrypted or compressed).
        h.store.put(BUCKET, "v.bin", b"version-2");
        let sealed = seed_tier_file_under_root(&h, "v.bin", b"sealed-version-2-with-a-tag").await;
        h.store.edit(BUCKET, "v.bin", |object| {
            object.transitioned = true;
            object.tier_remote_version = Some(sealed.clone());
            object.mod_time_unix = 1_800_000_000;
        });
        assert_eq!(h.pass().await.tier_linked, 1);
        wipe(&h, BUCKET);

        let status = restore(&h.service, &request(BUCKET)).await;

        assert_eq!(
            (status.restored, status.skipped_opaque, status.skipped_duplicate),
            (0, 1, 1),
            "{status:?}"
        );
        assert!(h.store.keys(BUCKET).is_empty(), "a stale version must not stand in for the current one");
    }

    #[tokio::test]
    async fn a_key_with_a_backup_copy_and_a_stale_tier_file_is_restored_once() {
        let h = harness().await;
        transition(&h, "a.txt", b"stale!!", b"stale!!").await;
        assert_eq!(h.pass().await.tier_linked, 1);
        // The key was written again after its transition; the tier file is still linked.
        h.store.put(BUCKET, "a.txt", b"fresh");
        let report = h.pass().await;
        assert_eq!((report.uploaded, report.failed), (1, 0));
        wipe(&h, BUCKET);

        let status = restore(
            &h.service,
            &RestoreRequest {
                overwrite: true,
                ..request(BUCKET)
            },
        )
        .await;

        assert_eq!((status.restored, status.skipped_duplicate, status.failed), (1, 1, 0), "{status:?}");
        assert_eq!(h.store.restored_writes().len(), 1);
        assert_eq!(h.store.object(BUCKET, "a.txt").body, b"fresh", "the backup copy wins over the tier file");
    }
}
