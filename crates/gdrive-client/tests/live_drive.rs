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

//! Opt-in check against a real Shared Drive. Never required in CI.
//!
//! Set `RUSTFS_GDRIVE_LIVE_TEST_CREDS` to the service-account key (a file path, or the JSON itself)
//! and `RUSTFS_GDRIVE_LIVE_TEST_DRIVE_ID` to a Shared Drive the account can write. Without both
//! variables the test reports that it was skipped and passes. All files are created under a fresh
//! folder that is deleted afterwards.

use rustfs_gdrive_client::fake_drive::FakeDrive;
use rustfs_gdrive_client::{CHUNK_GRANULARITY, DriveClient, DriveClientOptions, DriveError, FileMetadata, PropertyUpdate};
use tokio::io::AsyncReadExt;

const CREDS_VAR: &str = "RUSTFS_GDRIVE_LIVE_TEST_CREDS";
const DRIVE_ID_VAR: &str = "RUSTFS_GDRIVE_LIVE_TEST_DRIVE_ID";

fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 31 + 7) % 251).expect("value below 251 fits in u8"))
        .collect()
}

fn load_credentials(value: &str) -> std::io::Result<String> {
    if value.trim_start().starts_with('{') {
        Ok(value.to_string())
    } else {
        std::fs::read_to_string(value)
    }
}

async fn read_all(client: &DriveClient, id: &str, range: Option<(u64, Option<u64>)>) -> Result<Vec<u8>, DriveError> {
    let mut reader = client.download(id, range).await?;
    let mut out = Vec::new();
    reader.read_to_end(&mut out).await.map_err(DriveError::from)?;
    Ok(out)
}

/// Exercises every `DriveClient` call once. Returns the first failure so the caller can clean up first.
async fn exercise(client: &DriveClient, root: &str) -> Result<(), String> {
    let step = |name: &'static str| move |err: DriveError| format!("{name}: {err}");

    let sub = client
        .ensure_folder(root, "nested")
        .await
        .map_err(step("ensure_folder nested"))?;
    let again = client
        .ensure_folder(root, "nested")
        .await
        .map_err(step("ensure_folder repeat"))?;
    if sub != again {
        return Err("ensure_folder is not idempotent against the live API".to_string());
    }

    // Simple (multipart) upload with metadata.
    let small = pattern(4096);
    let mut meta = FileMetadata::default();
    meta.app_properties.insert("rfs_live".into(), "1".into());
    meta.description = Some("rustfs live test".into());
    let simple = client
        .upload(root, "small.bin", 4096, &small[..], &meta)
        .await
        .map_err(step("simple upload"))?;
    if simple.size != Some(4096) {
        return Err(format!("simple upload size {:?}", simple.size));
    }
    let fetched = client.get(&simple.id).await.map_err(step("get"))?;
    if fetched.app_properties.get("rfs_live").map(String::as_str) != Some("1") || !fetched.parents.contains(&root.to_string()) {
        return Err("simple upload lost its metadata or parent".to_string());
    }
    if read_all(client, &simple.id, None).await.map_err(step("download"))? != small {
        return Err("simple upload round trip differs".to_string());
    }
    if read_all(client, &simple.id, Some((10, Some(19))))
        .await
        .map_err(step("range download"))?
        != small[10..20]
    {
        return Err("range download returned the wrong bytes".to_string());
    }

    // Resumable upload spanning several chunks.
    let granule = usize::try_from(CHUNK_GRANULARITY).map_err(|e| e.to_string())?;
    let large = pattern(granule * 2 + 123);
    let large_len = u64::try_from(large.len()).map_err(|e| e.to_string())?;
    let resumable = client
        .upload(root, "large.bin", large_len, &large[..], &FileMetadata::default())
        .await
        .map_err(step("resumable upload"))?;
    if read_all(client, &resumable.id, None).await.map_err(step("download large"))? != large {
        return Err("resumable upload round trip differs".to_string());
    }

    // Properties, lookup and listing.
    let mut update = PropertyUpdate::default();
    update.app_properties.insert("rfs_live".into(), None);
    update.app_properties.insert("rfs_key".into(), Some("v".into()));
    client
        .update_properties(&simple.id, &update)
        .await
        .map_err(step("update_properties"))?;
    let found = client
        .find_by_property(root, "rfs_key", "v")
        .await
        .map_err(step("find_by_property"))?;
    if found.len() != 1 || found[0].id != simple.id {
        return Err(format!("find_by_property returned {} files", found.len()));
    }
    let listing = client.list_children(root, None).await.map_err(step("list_children"))?;
    if listing.files.len() != 3 {
        return Err(format!("expected 3 children (nested, small, large), saw {}", listing.files.len()));
    }

    // Move, trash, delete.
    let moved = client
        .move_to(&simple.id, &sub, Some("renamed.bin"))
        .await
        .map_err(step("move_to"))?;
    if moved.parents != vec![sub.clone()] || moved.name != "renamed.bin" {
        return Err("move_to did not re-parent and rename".to_string());
    }
    let trashed = client.trash(&resumable.id).await.map_err(step("trash"))?;
    if !trashed.trashed {
        return Err("trash did not mark the file trashed".to_string());
    }
    client.delete(&resumable.id).await.map_err(step("delete"))?;
    match client.get(&resumable.id).await {
        Err(DriveError::NotFound) => {}
        other => return Err(format!("deleted file should be NotFound, got {other:?}")),
    }
    Ok(())
}

#[tokio::test]
async fn live_shared_drive_round_trip() {
    let (Ok(creds), Ok(drive_id)) = (std::env::var(CREDS_VAR), std::env::var(DRIVE_ID_VAR)) else {
        eprintln!("skipped: set {CREDS_VAR} and {DRIVE_ID_VAR} to run against a real Shared Drive");
        return;
    };
    let json = load_credentials(&creds).expect("read service-account key from RUSTFS_GDRIVE_LIVE_TEST_CREDS");
    let options = DriveClientOptions {
        shared_drive_id: Some(drive_id.clone()),
        // Small chunks so a modest file exercises multi-chunk resumable upload.
        simple_upload_max_bytes: 64 * 1024,
        resumable_chunk_bytes: CHUNK_GRANULARITY,
        ..DriveClientOptions::default()
    };
    let client = DriveClient::from_service_account_json(&json, options).expect("build live client");

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let root = client
        .ensure_folder(&drive_id, &format!("rustfs-live-test-{}-{unique}", std::process::id()))
        .await
        .expect("create live-test root folder");

    let outcome = exercise(&client, &root).await;
    let cleanup = client.delete(&root).await;

    if let Err(message) = outcome {
        panic!("live Drive check failed: {message}");
    }
    cleanup.expect("delete live-test root folder");
}

/// Keeps the live script itself honest: it must pass against the fake, so a live failure points at Drive.
#[tokio::test]
async fn live_script_passes_against_the_fake() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let client = drive
        .client_with(DriveClientOptions {
            simple_upload_max_bytes: 64 * 1024,
            resumable_chunk_bytes: CHUNK_GRANULARITY,
            ..drive.client_options()
        })
        .expect("build client");
    let root = client
        .ensure_folder(drive.drive_id(), "live-script-root")
        .await
        .expect("create root folder");
    exercise(&client, &root).await.expect("live script against the fake");
}
