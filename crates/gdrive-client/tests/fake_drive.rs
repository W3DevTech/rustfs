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

//! `DriveClient` against the in-process `FakeDrive`.

use futures::future::BoxFuture;
use reqwest::header::HeaderValue;
use rustfs_gdrive_client::fake_drive::{FakeDrive, FakeOp, Fault, FaultKind};
use rustfs_gdrive_client::{
    CHUNK_GRANULARITY, DriveClient, DriveClientOptions, DriveError, FOLDER_MIME_TYPE, FileMetadata, PropertyUpdate,
    ServiceAccountTokens, TokenProvider,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 31 + 7) % 251).expect("value below 251 fits in u8"))
        .collect()
}

async fn setup() -> (FakeDrive, DriveClient) {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let client = drive.client().expect("build client");
    (drive, client)
}

fn chunk() -> usize {
    usize::try_from(CHUNK_GRANULARITY).expect("chunk granularity fits usize")
}

fn meta_with(key: &str, value: &str) -> FileMetadata {
    let mut meta = FileMetadata::default();
    meta.app_properties.insert(key.to_string(), value.to_string());
    meta
}

async fn read_all(client: &DriveClient, id: &str, range: Option<(u64, Option<u64>)>) -> Vec<u8> {
    let mut reader = client.download(id, range).await.expect("start download");
    let mut out = Vec::new();
    reader.read_to_end(&mut out).await.expect("read download body");
    out
}

#[tokio::test]
async fn ensure_folder_is_idempotent_and_nests() {
    let (drive, client) = setup().await;
    let first = client
        .ensure_folder(drive.drive_id(), "rustfs-deploy")
        .await
        .expect("create folder");
    let again = client
        .ensure_folder(drive.drive_id(), "rustfs-deploy")
        .await
        .expect("find folder");
    assert_eq!(first, again);
    let nested = client.ensure_folder(&first, "backup").await.expect("create nested folder");
    assert_ne!(nested, first);
    let folders: Vec<_> = drive
        .files()
        .into_iter()
        .filter(|f| f.mime_type == FOLDER_MIME_TYPE)
        .collect();
    assert_eq!(folders.len(), 2, "exactly one folder per name");
    assert_eq!(drive.file(&nested).expect("nested stored").parents, vec![first]);
}

#[tokio::test]
async fn concurrent_ensure_folder_converges_on_one_folder() {
    let (drive, client) = setup().await;
    let root = drive.drive_id().to_string();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = client.clone();
        let root = root.clone();
        tasks.push(tokio::spawn(async move { client.ensure_folder(&root, "shared").await }));
    }
    let mut ids = Vec::new();
    for task in tasks {
        ids.push(task.await.expect("join").expect("ensure_folder"));
    }
    assert!(ids.iter().all(|id| *id == ids[0]), "all callers see the same folder: {ids:?}");
    let remaining = drive.files().into_iter().filter(|f| f.name == "shared").count();
    assert_eq!(remaining, 1, "duplicates created by racing callers are removed");
}

#[tokio::test]
async fn small_upload_uses_one_request_and_round_trips_metadata() {
    let (drive, client) = setup().await;
    let data = pattern(1500);
    let mut meta = meta_with("rfs_b", "bucket-1");
    meta.properties.insert("m00".into(), "blob".into());
    meta.description = Some("hint".into());
    meta.mime_type = Some("text/plain".into());
    let file = client
        .upload(drive.drive_id(), "obj", 1500, &data[..], &meta)
        .await
        .expect("upload");
    assert_eq!(file.size, Some(1500));
    assert_eq!(file.mime_type, "text/plain");
    assert_eq!(file.parents, vec![drive.drive_id().to_string()]);
    assert_eq!(file.app_properties.get("rfs_b").map(String::as_str), Some("bucket-1"));
    assert_eq!(file.properties.get("m00").map(String::as_str), Some("blob"));
    assert_eq!(file.description.as_deref(), Some("hint"));
    assert_eq!(drive.file(&file.id).expect("stored").content.as_ref(), &data[..]);
    assert_eq!(drive.count(FakeOp::UploadSimple), 1);
    assert_eq!(drive.count(FakeOp::UploadStart), 0);
}

#[tokio::test]
async fn zero_byte_upload_creates_empty_file() {
    let (drive, client) = setup().await;
    let file = client
        .upload(drive.drive_id(), "empty", 0, &b""[..], &FileMetadata::default())
        .await
        .expect("upload");
    assert_eq!(file.size, Some(0));
    assert!(read_all(&client, &file.id, None).await.is_empty());
}

#[tokio::test]
async fn large_upload_uses_a_resumable_session_in_chunks() {
    let (drive, client) = setup().await;
    let len = chunk() * 3 + 1000;
    let data = pattern(len);
    let file = client
        .upload(
            drive.drive_id(),
            "big",
            u64::try_from(len).expect("len"),
            &data[..],
            &meta_with("rfs_kind", "backup"),
        )
        .await
        .expect("resumable upload");
    assert_eq!(drive.file(&file.id).expect("stored").content.as_ref(), &data[..]);
    assert_eq!(drive.count(FakeOp::UploadStart), 1);
    assert_eq!(drive.count(FakeOp::UploadChunk), 4);
    assert_eq!(drive.count(FakeOp::UploadSimple), 0);
    assert_eq!(
        file.app_properties.get("rfs_kind").map(String::as_str),
        Some("backup"),
        "metadata rides on session start"
    );
}

/// Property: whichever chunk is interrupted, and however much of it the server kept, the upload completes intact.
#[tokio::test]
async fn resumable_upload_survives_interruption_at_any_chunk() {
    let len = chunk() * 3 + 4321;
    let data = pattern(len);
    let chunks = 4u32;
    let accepted = [0usize, 1, 1000, chunk() - 1, chunk()];
    for interrupted in 0..chunks {
        for accept_bytes in accepted {
            let (drive, client) = setup().await;
            drive.inject(Fault::new(FakeOp::UploadChunk, 1, FaultKind::InterruptChunk { accept_bytes }).after(interrupted));
            let file = client
                .upload(
                    drive.drive_id(),
                    "big",
                    u64::try_from(len).expect("len"),
                    &data[..],
                    &FileMetadata::default(),
                )
                .await
                .unwrap_or_else(|err| panic!("chunk {interrupted} keeping {accept_bytes} bytes: {err}"));
            assert_eq!(
                drive.file(&file.id).expect("stored").content.as_ref(),
                &data[..],
                "content differs after interrupting chunk {interrupted} keeping {accept_bytes} bytes"
            );
            assert_eq!(drive.count(FakeOp::UploadStatus), 1, "one status query per interruption");
            assert_eq!(drive.files().len(), 1, "no duplicate file from the retry");
        }
    }
}

#[tokio::test]
async fn resumable_upload_survives_repeated_interruptions() {
    let (drive, client) = setup().await;
    let len = chunk() * 2 + 10;
    let data = pattern(len);
    // Every chunk request fails three times in a row, keeping a few more bytes each time.
    for keep in [10usize, 20, 30] {
        drive.inject(Fault::new(FakeOp::UploadChunk, 1, FaultKind::InterruptChunk { accept_bytes: keep }));
    }
    let file = client
        .upload(
            drive.drive_id(),
            "big",
            u64::try_from(len).expect("len"),
            &data[..],
            &FileMetadata::default(),
        )
        .await
        .expect("upload after repeated interruptions");
    assert_eq!(drive.file(&file.id).expect("stored").content.as_ref(), &data[..]);
}

#[tokio::test]
async fn resumable_upload_gives_up_after_max_retries() {
    let (drive, client) = setup().await;
    let len = chunk() * 2;
    drive.inject(Fault::new(
        FakeOp::UploadChunk,
        100,
        FaultKind::Status {
            status: 503,
            reason: "backendError",
        },
    ));
    let err = client
        .upload(
            drive.drive_id(),
            "big",
            u64::try_from(len).expect("len"),
            &pattern(len)[..],
            &FileMetadata::default(),
        )
        .await
        .expect_err("persistent 503 must fail");
    assert!(matches!(err, DriveError::Transient(503)), "got {err:?}");
    assert!(drive.files().is_empty(), "no partial file is committed");
}

#[tokio::test]
async fn expired_session_surfaces_not_found() {
    let (drive, client) = setup().await;
    let len = chunk() * 2;
    drive.inject(Fault::new(
        FakeOp::UploadChunk,
        1,
        FaultKind::Status {
            status: 404,
            reason: "notFound",
        },
    ));
    let err = client
        .upload(
            drive.drive_id(),
            "big",
            u64::try_from(len).expect("len"),
            &pattern(len)[..],
            &FileMetadata::default(),
        )
        .await
        .expect_err("expired session");
    assert!(matches!(err, DriveError::NotFound), "got {err:?}");
}

#[tokio::test]
async fn update_content_replaces_bytes_without_adding_items() {
    let (drive, client) = setup().await;
    let created = client
        .upload(drive.drive_id(), "obj", 10, &pattern(10)[..], &meta_with("rfs_e", "etag-1"))
        .await
        .expect("create");
    let small = pattern(77);
    let updated = client
        .update_content(&created.id, 77, &small[..], &meta_with("rfs_e", "etag-2"))
        .await
        .expect("simple update");
    assert_eq!(updated.id, created.id);
    assert_eq!(updated.app_properties.get("rfs_e").map(String::as_str), Some("etag-2"));
    assert_eq!(updated.name, "obj", "an update without a name keeps it");
    assert_eq!(drive.file(&created.id).expect("stored").content.as_ref(), &small[..]);

    let len = chunk() + 5;
    let large = pattern(len);
    client
        .update_content(&created.id, u64::try_from(len).expect("len"), &large[..], &FileMetadata::default())
        .await
        .expect("resumable update");
    assert_eq!(drive.file(&created.id).expect("stored").content.as_ref(), &large[..]);
    assert_eq!(drive.files().len(), 1, "overwrite keeps the item count flat");
}

#[tokio::test]
async fn short_source_fails_before_any_file_is_created() {
    let (drive, client) = setup().await;
    let err = client
        .upload(drive.drive_id(), "obj", 100, &pattern(40)[..], &FileMetadata::default())
        .await
        .expect_err("source shorter than declared size");
    assert!(
        matches!(err, DriveError::Io(ref io) if io.kind() == std::io::ErrorKind::UnexpectedEof),
        "got {err:?}"
    );
    assert!(drive.files().is_empty());
}

#[tokio::test]
async fn oversized_property_is_rejected_without_a_request() {
    let (drive, client) = setup().await;
    let err = client
        .upload(drive.drive_id(), "obj", 1, &b"x"[..], &meta_with("k", &"v".repeat(200)))
        .await
        .expect_err("property over 124 bytes");
    assert!(matches!(err, DriveError::InvalidRequest(_)), "got {err:?}");
    assert!(drive.journal().is_empty(), "validation happens before any request");
}

#[tokio::test]
async fn download_full_and_ranges() {
    let (drive, client) = setup().await;
    let data = pattern(5000);
    let file = client
        .upload(drive.drive_id(), "obj", 5000, &data[..], &FileMetadata::default())
        .await
        .expect("upload");
    assert_eq!(read_all(&client, &file.id, None).await, data);
    assert_eq!(read_all(&client, &file.id, Some((0, None))).await, data);
    assert_eq!(
        read_all(&client, &file.id, Some((10, Some(19)))).await,
        data[10..=19].to_vec(),
        "last byte is inclusive"
    );
    assert_eq!(read_all(&client, &file.id, Some((4990, None))).await, data[4990..].to_vec());
    let reader = client
        .download(&file.id, Some((100, Some(199))))
        .await
        .expect("ranged download");
    assert_eq!(reader.content_length(), Some(100));
}

#[tokio::test]
async fn download_error_cases() {
    let (drive, client) = setup().await;
    let file = client
        .upload(drive.drive_id(), "obj", 10, &pattern(10)[..], &FileMetadata::default())
        .await
        .expect("upload");
    assert!(matches!(client.download("missing", None).await, Err(DriveError::NotFound)));
    assert!(matches!(
        client.download(&file.id, Some((5, Some(4)))).await,
        Err(DriveError::InvalidRequest(_))
    ));
    assert!(
        matches!(client.download(&file.id, Some((50, None))).await, Err(DriveError::InvalidRequest(_))),
        "416 is a request error, not a retry"
    );
}

#[tokio::test]
async fn truncated_download_body_is_an_error_not_a_short_read() {
    let (drive, client) = setup().await;
    let data = pattern(100_000);
    let file = client
        .upload(drive.drive_id(), "obj", 100_000, &data[..], &FileMetadata::default())
        .await
        .expect("upload");
    drive.inject(Fault::new(FakeOp::Download, 1, FaultKind::TruncateBody { after_bytes: 1000 }));
    let mut reader = client.download(&file.id, None).await.expect("headers arrive");
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("body shorter than Content-Length must fail");
    assert!(out.len() < data.len(), "read {} of {}", out.len(), data.len());
    assert_eq!(
        drive.count(FakeOp::Download),
        1,
        "a mid-body failure is reported, not silently retried: {err}"
    );
}

#[tokio::test]
async fn rate_limited_requests_are_retried_with_retry_after() {
    let (drive, client) = setup().await;
    let file = client
        .upload(drive.drive_id(), "obj", 1, &b"x"[..], &FileMetadata::default())
        .await
        .expect("upload");
    drive.clear_journal();
    drive.inject(Fault::new(
        FakeOp::GetMetadata,
        2,
        FaultKind::RateLimited {
            retry_after_secs: Some(0),
        },
    ));
    let got = client.get(&file.id).await.expect("succeeds after two 429s");
    assert_eq!(got.id, file.id);
    assert_eq!(drive.count(FakeOp::GetMetadata), 3);
}

#[tokio::test]
async fn transient_errors_exhaust_retries_with_the_final_error() {
    let (drive, client) = setup().await;
    drive.inject(Fault::new(
        FakeOp::GetMetadata,
        100,
        FaultKind::Status {
            status: 500,
            reason: "backendError",
        },
    ));
    let err = client.get("anything").await.expect_err("persistent 500");
    assert!(matches!(err, DriveError::Transient(500)), "got {err:?}");
    assert_eq!(
        drive.count(FakeOp::GetMetadata),
        usize::try_from(client.options().max_retries).expect("retries") + 1
    );
}

#[tokio::test]
async fn terminal_errors_are_not_retried() {
    let (drive, client) = setup().await;
    let cases = [
        ("storageQuotaExceeded", "storage_quota"),
        ("teamDriveFileLimitExceeded", "item_limit"),
        ("dailyLimitExceeded", "daily_upload_limit"),
    ];
    for (reason, class) in cases {
        drive.clear_journal();
        drive.inject(Fault::new(FakeOp::GetMetadata, 1, FaultKind::Status { status: 403, reason }));
        let err = client.get("x").await.expect_err("terminal error");
        assert_eq!(err.class(), class, "reason {reason}");
        assert!(!err.is_retryable());
        assert_eq!(drive.count(FakeOp::GetMetadata), 1, "{reason} must not be retried");
    }
}

#[tokio::test]
async fn item_limit_blocks_creation() {
    let (drive, client) = setup().await;
    drive.set_item_limit(Some(2));
    client
        .ensure_folder(drive.drive_id(), "a")
        .await
        .expect("room for one item beside the root");
    let err = client.ensure_folder(drive.drive_id(), "b").await.expect_err("limit reached");
    assert!(matches!(err, DriveError::ItemLimit), "got {err:?}");
}

struct RotatingToken {
    forced: AtomicU32,
}

impl TokenProvider for RotatingToken {
    fn authorization(&self, force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>> {
        if force_refresh {
            self.forced.fetch_add(1, Ordering::SeqCst);
        }
        let token = if force_refresh { "Bearer fresh" } else { "Bearer stale" };
        Box::pin(async move { Ok(HeaderValue::from_static(token)) })
    }
}

#[tokio::test]
async fn rejected_token_is_refreshed_once_then_succeeds() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    drive.require_token("fresh");
    let provider = Arc::new(RotatingToken {
        forced: AtomicU32::new(0),
    });
    let client = DriveClient::with_token_provider(provider.clone(), drive.client_options()).expect("client");
    client
        .get(drive.drive_id())
        .await
        .expect("second attempt uses the refreshed token");
    assert_eq!(provider.forced.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn persistent_401_fails_with_auth_after_one_refresh() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    drive.require_token("never-issued");
    let provider = Arc::new(RotatingToken {
        forced: AtomicU32::new(0),
    });
    let client = DriveClient::with_token_provider(provider.clone(), drive.client_options()).expect("client");
    let err = client.get(drive.drive_id()).await.expect_err("token never accepted");
    assert!(matches!(err, DriveError::Auth(_)), "got {err:?}");
    assert_eq!(provider.forced.load(Ordering::SeqCst), 1, "refresh is attempted exactly once");
    assert_eq!(drive.count(FakeOp::GetMetadata), 2);
}

#[tokio::test]
async fn listing_find_and_pagination() {
    let (drive, client) = setup().await;
    drive.set_page_size_cap(Some(2));
    let folder = client.ensure_folder(drive.drive_id(), "backup").await.expect("folder");
    for i in 0..5 {
        client
            .upload(&folder, &format!("o{i}"), 1, &b"x"[..], &meta_with("rfs_kh", &format!("h{}", i % 2)))
            .await
            .expect("upload");
    }
    let mut names = Vec::new();
    let mut token: Option<String> = None;
    let mut pages = 0;
    loop {
        let page = client.list_children(&folder, token.as_deref()).await.expect("page");
        names.extend(page.files.into_iter().map(|f| f.name));
        pages += 1;
        match page.next_page_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(names, ["o0", "o1", "o2", "o3", "o4"]);

    let by_property = client
        .find_by_property(&folder, "rfs_kh", "h0")
        .await
        .expect("find by property");
    assert_eq!(
        by_property.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
        ["o0", "o2", "o4"],
        "all pages are followed"
    );
    assert!(
        client
            .find_by_property(&folder, "rfs_kh", "nope")
            .await
            .expect("find")
            .is_empty()
    );
    assert_eq!(client.find_by_name(&folder, "o3").await.expect("find by name").len(), 1);
}

#[tokio::test]
async fn names_with_quotes_and_backslashes_are_matched_literally() {
    let (drive, client) = setup().await;
    let tricky = r"it's a \ name";
    client
        .upload(drive.drive_id(), tricky, 1, &b"x"[..], &FileMetadata::default())
        .await
        .expect("upload");
    client
        .upload(drive.drive_id(), "other", 1, &b"x"[..], &FileMetadata::default())
        .await
        .expect("upload");
    let found = client.find_by_name(drive.drive_id(), tricky).await.expect("find");
    assert_eq!(found.len(), 1);
    let injected = client
        .find_by_name(drive.drive_id(), "x' or name = 'other")
        .await
        .expect("find");
    assert!(injected.is_empty(), "a quote in the name cannot widen the query");
}

#[tokio::test]
async fn update_properties_merges_and_removes() {
    let (drive, client) = setup().await;
    let mut meta = meta_with("keep", "1");
    meta.app_properties.insert("drop".into(), "1".into());
    let file = client
        .upload(drive.drive_id(), "obj", 1, &b"x"[..], &meta)
        .await
        .expect("upload");
    let mut update = PropertyUpdate::default();
    update.app_properties.insert("drop".into(), None);
    update.app_properties.insert("added".into(), Some("2".into()));
    update.properties.insert("pub".into(), Some("3".into()));
    let updated = client.update_properties(&file.id, &update).await.expect("update");
    assert_eq!(updated.app_properties.get("keep").map(String::as_str), Some("1"));
    assert_eq!(updated.app_properties.get("added").map(String::as_str), Some("2"));
    assert!(!updated.app_properties.contains_key("drop"));
    assert_eq!(updated.properties.get("pub").map(String::as_str), Some("3"));

    let mut oversized = PropertyUpdate::default();
    oversized.app_properties.insert("k".into(), Some("v".repeat(200)));
    assert!(matches!(
        client.update_properties(&file.id, &oversized).await,
        Err(DriveError::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn trash_hides_from_listings_and_delete_removes() {
    let (drive, client) = setup().await;
    let keep = client
        .upload(drive.drive_id(), "keep", 1, &b"x"[..], &meta_with("rfs_kh", "h"))
        .await
        .expect("upload");
    let gone = client
        .upload(drive.drive_id(), "gone", 1, &b"x"[..], &meta_with("rfs_kh", "h"))
        .await
        .expect("upload");
    let trashed = client.trash(&gone.id).await.expect("trash");
    assert!(trashed.trashed);
    let visible = client.find_by_property(drive.drive_id(), "rfs_kh", "h").await.expect("find");
    assert_eq!(visible.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(), [keep.id.as_str()]);
    assert!(drive.file(&gone.id).is_some(), "trash keeps the item");

    client.delete(&gone.id).await.expect("delete");
    assert!(drive.file(&gone.id).is_none());
    assert!(matches!(client.delete(&gone.id).await, Err(DriveError::NotFound)));
}

#[tokio::test]
async fn move_to_reparents_and_renames() {
    let (drive, client) = setup().await;
    let src = client.ensure_folder(drive.drive_id(), "src").await.expect("folder");
    let dst = client.ensure_folder(drive.drive_id(), "dst").await.expect("folder");
    let file = client
        .upload(&src, "a", 1, &b"x"[..], &FileMetadata::default())
        .await
        .expect("upload");
    let moved = client.move_to(&file.id, &dst, Some("b")).await.expect("move");
    assert_eq!(moved.parents, vec![dst.clone()]);
    assert_eq!(moved.name, "b");
    let kept = client.move_to(&file.id, &src, None).await.expect("move back");
    assert_eq!(kept.parents, vec![src]);
    assert_eq!(kept.name, "b", "no new name keeps the current one");
}

#[tokio::test]
async fn request_pacing_spaces_calls() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let options = DriveClientOptions {
        max_requests_per_second: Some(50),
        ..drive.client_options()
    };
    let client = drive.client_with(options).expect("client");
    let started = Instant::now();
    for _ in 0..6 {
        client.get(drive.drive_id()).await.expect("get");
    }
    assert!(
        started.elapsed() >= Duration::from_millis(5 * 20),
        "6 calls at 50/s take at least 100ms, took {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn service_account_errors_never_echo_key_material() {
    let secret = "SUPER-SECRET-KEY-MATERIAL";
    let malformed = format!(r#"{{"private_key":"{secret}""#);
    let not_a_key = format!(r#"{{"type":"service_account","private_key":"{secret}","client_email":"sa@example.iam"}}"#);
    for input in [malformed, not_a_key] {
        let err = ServiceAccountTokens::from_json(&input).expect_err("unusable key");
        assert!(matches!(err, DriveError::Auth(_)), "got {err:?}");
        assert!(!format!("{err} {err:?}").contains(secret), "error leaked key material");
        let err = DriveClient::from_service_account_json(&input, DriveClientOptions::default()).expect_err("unusable key");
        assert!(!format!("{err} {err:?}").contains(secret), "client error leaked key material");
    }
}

#[tokio::test]
async fn invalid_options_are_rejected() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let bad_chunk = DriveClientOptions {
        resumable_chunk_bytes: 1000,
        ..drive.client_options()
    };
    assert!(drive.client_with(bad_chunk).is_err());
    let bad_base = DriveClientOptions {
        api_base: "not a url".into(),
        ..drive.client_options()
    };
    assert!(drive.client_with(bad_base).is_err());
}
