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

//! Google Drive backup, restore and ILM tier against a fake Drive server.
//!
//! The `FakeDrive` runs in the test process; the real `rustfs` binary reaches it through
//! `RUSTFS_E2E_GDRIVE_API_BASE`, which only a server built with `e2e-test-hooks` honors. The
//! service-account key is generated per test, and the fake accepts the self-signed token the server
//! presents.
//!
//! * `backup_wipe_restore_*`: write objects, wait for the backup, delete them, restore, and compare
//!   bytes and metadata.
//! * `ilm_transition_to_drive_*`: transition an object to a Drive tier and read it back through Drive.
//! * `a_transitioned_object_is_restored_*`: restore an object whose only copy is its tier file.

use crate::common::{RustFSTestEnvironment, admin_request, init_logging, rustfs_binary_path_with_features};
use aws_sdk_s3::Client;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::Tag;
use http::{Method, StatusCode};
use rcgen::{KeyPair, PKCS_RSA_SHA256};
use rustfs_gdrive_client::fake_drive::{FakeDrive, FakeOp};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::error::Error;
use std::time::{Duration, Instant};
use tracing::info;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const BUCKET: &str = "gdrive-backup-e2e";
const TIER_BUCKET: &str = "gdrive-tier-e2e";
const TIER_NAME: &str = "GDRIVETIER";
const DEADLINE: Duration = Duration::from_secs(120);
/// Features the server binary needs: the Drive code paths and the endpoint override.
const REQUIRED_FEATURES: &str = "e2e-test-hooks,gdrive";

const STATUS_PATH: &str = "/rustfs/admin/v3/backup/status";
const RECONCILE_PATH: &str = "/rustfs/admin/v3/backup/reconcile";
const RESTORE_PATH: &str = "/rustfs/admin/v3/backup/restore";
const RESTORE_STATUS_PATH: &str = "/rustfs/admin/v3/backup/restore/status";

struct Fixture {
    key: &'static str,
    body: Vec<u8>,
    content_type: &'static str,
    metadata: [(&'static str, &'static str); 2],
    tags: [(&'static str, &'static str); 2],
}

fn fixtures() -> Vec<Fixture> {
    // A body larger than the client's single-request threshold exercises the resumable upload too.
    let large: Vec<u8> = (0..6 * 1024 * 1024 + 17)
        .map(|i: usize| u8::try_from((i * 31 + i / 251) % 256).unwrap_or(0))
        .collect();
    vec![
        Fixture {
            key: "photos/2026/cat.png",
            body: b"\x89PNG not really a png, but bytes all the same".to_vec(),
            content_type: "image/png",
            metadata: [("owner", "ada"), ("camera", "x100")],
            tags: [("album", "pets"), ("year", "2026")],
        },
        Fixture {
            key: "docs/with space/ünï.txt",
            body: b"hello restore".to_vec(),
            content_type: "text/plain; charset=utf-8",
            metadata: [("owner", "grace"), ("lang", "en")],
            tags: [("kind", "doc"), ("team", "blue")],
        },
        Fixture {
            key: "empty.bin",
            body: Vec::new(),
            content_type: "application/octet-stream",
            metadata: [("owner", "nobody"), ("note", "zero bytes")],
            tags: [("kind", "empty"), ("team", "red")],
        },
        Fixture {
            key: "big/large.dat",
            body: large,
            content_type: "application/x-large",
            metadata: [("owner", "linus"), ("note", "multi-chunk")],
            tags: [("kind", "bulk"), ("team", "green")],
        },
    ]
}

/// A service-account key with a freshly generated RSA key. The server signs a JWT-bearer assertion with it
/// and exchanges it at `drive`'s token endpoint, so the key must name that endpoint and not Google's.
fn service_account_json(drive: &FakeDrive) -> String {
    let key = KeyPair::generate_for(&PKCS_RSA_SHA256).expect("generate an RSA key pair");
    json!({
        "type": "service_account",
        "project_id": "rustfs-e2e",
        "private_key_id": "e2e-key-id",
        "private_key": key.serialize_pem(),
        "client_email": "backup@rustfs-e2e.iam.gserviceaccount.com",
        "client_id": "1",
        "token_uri": drive.token_uri(),
    })
    .to_string()
}

async fn start_drive() -> TestResult<FakeDrive> {
    rustfs_binary_path_with_features(Some(REQUIRED_FEATURES));
    let drive = FakeDrive::start().await?;
    drive.accept_any_token();
    Ok(drive)
}

/// Environment that points the server at `drive` and keeps loopback traffic off any proxy.
fn drive_env(drive: &FakeDrive, creds: &str) -> Vec<(String, String)> {
    vec![
        ("RUSTFS_E2E_GDRIVE_API_BASE".to_string(), drive.base_url()),
        ("RUSTFS_BACKUP_GDRIVE_CREDENTIALS_SECRET".to_string(), creds.to_string()),
        ("RUSTFS_BACKUP_GDRIVE_SHARED_DRIVE_ID".to_string(), drive.drive_id().to_string()),
        ("NO_PROXY".to_string(), "127.0.0.1,localhost".to_string()),
        ("no_proxy".to_string(), "127.0.0.1,localhost".to_string()),
        ("HTTP_PROXY".to_string(), String::new()),
        ("HTTPS_PROXY".to_string(), String::new()),
        ("http_proxy".to_string(), String::new()),
        ("https_proxy".to_string(), String::new()),
    ]
}

async fn start_server(env: &mut RustFSTestEnvironment, vars: &[(String, String)]) -> TestResult {
    let borrowed: Vec<(&str, &str)> = vars.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    env.start_rustfs_server_with_env(vec![], &borrowed).await
}

async fn admin(env: &RustFSTestEnvironment, method: Method, path: &str, body: Option<Value>) -> TestResult<(StatusCode, String)> {
    admin_request(&env.url, method, path, body.map(|b| b.to_string()), &env.access_key, &env.secret_key).await
}

async fn admin_json(env: &RustFSTestEnvironment, method: Method, path: &str, body: Option<Value>) -> TestResult<Value> {
    let (status, text) = admin(env, method.clone(), path, body).await?;
    if !status.is_success() {
        return Err(format!("{method} {path} failed: {status} {text}").into());
    }
    Ok(serde_json::from_str(&text)?)
}

async fn wait_for<T, Fut>(what: &str, mut probe: impl FnMut() -> Fut) -> TestResult<T>
where
    Fut: std::future::Future<Output = TestResult<Option<T>>>,
{
    let start = Instant::now();
    loop {
        if let Some(value) = probe().await? {
            return Ok(value);
        }
        if start.elapsed() >= DEADLINE {
            return Err(format!("timed out after {}s waiting for {what}", DEADLINE.as_secs()).into());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn put_fixture(client: &Client, fixture: &Fixture) -> TestResult {
    let tagging = fixture
        .tags
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let mut request = client
        .put_object()
        .bucket(BUCKET)
        .key(fixture.key)
        .body(ByteStream::from(fixture.body.clone()))
        .content_type(fixture.content_type)
        .cache_control("max-age=60")
        .tagging(tagging);
    for (name, value) in fixture.metadata {
        request = request.metadata(name, value);
    }
    request.send().await?;
    Ok(())
}

async fn assert_restored(client: &Client, fixture: &Fixture) -> TestResult {
    let key = fixture.key;
    let got = client.get_object().bucket(BUCKET).key(key).send().await?;
    assert_eq!(got.content_type(), Some(fixture.content_type), "content type of {key}");
    assert_eq!(got.cache_control(), Some("max-age=60"), "cache control of {key}");
    let metadata: BTreeMap<String, String> = got.metadata().cloned().unwrap_or_default().into_iter().collect();
    let expected: BTreeMap<String, String> = fixture
        .metadata
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    assert_eq!(metadata, expected, "user metadata of {key}");
    let body = got.body.collect().await?.into_bytes();
    assert!(body.as_ref() == fixture.body.as_slice(), "bytes of {key} differ from what was written");

    let tags = client.get_object_tagging().bucket(BUCKET).key(key).send().await?;
    let tags: BTreeMap<String, String> = tags
        .tag_set()
        .iter()
        .map(|Tag { key, value, .. }| (key.clone(), value.clone()))
        .collect();
    let expected_tags: BTreeMap<String, String> = fixture
        .tags
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    assert_eq!(tags, expected_tags, "tags of {key}");
    Ok(())
}

/// Start a restore, waiting out the leader lock while a backup pass still holds it.
async fn start_restore(env: &RustFSTestEnvironment, request: Value) -> TestResult<Value> {
    wait_for("the backup leader lock to free up", || async {
        let (status, body) = admin(env, Method::POST, RESTORE_PATH, Some(request.clone())).await?;
        match status {
            StatusCode::ACCEPTED => Ok(Some(serde_json::from_str::<Value>(&body)?)),
            StatusCode::CONFLICT if body.contains("RestoreBusy") => Ok(None),
            other => Err(format!("starting the restore failed: {other} {body}").into()),
        }
    })
    .await
}

async fn wait_for_restore_end(env: &RustFSTestEnvironment) -> TestResult<Value> {
    wait_for("the restore to finish", || async {
        let status = admin_json(env, Method::GET, RESTORE_STATUS_PATH, None).await?;
        Ok((status["state"] != "running").then_some(status))
    })
    .await
}

fn count(status: &Value, field: &str) -> u64 {
    status[field].as_u64().unwrap_or_default()
}

#[tokio::test]
async fn backup_wipe_restore_preserves_bytes_and_metadata() -> TestResult {
    init_logging();
    let drive = start_drive().await?;
    let creds = service_account_json(&drive);
    let mut env = RustFSTestEnvironment::new().await?;
    let mut vars = drive_env(&drive, &creds);
    vars.push(("RUSTFS_BACKUP_GDRIVE_ENABLE".to_string(), "on".to_string()));
    start_server(&mut env, &vars).await?;
    let client = env.create_s3_client();
    env.create_test_bucket(BUCKET).await?;

    let fixtures = fixtures();
    for fixture in &fixtures {
        put_fixture(&client, fixture).await?;
    }
    let expected_files = u64::try_from(fixtures.len())?;

    // The change hints back the keys up within seconds; the explicit pass covers any hint the queue dropped.
    admin(&env, Method::POST, RECONCILE_PATH, None).await?;
    let status = wait_for("every object to be backed up", || async {
        let status = admin_json(&env, Method::GET, STATUS_PATH, None).await?;
        Ok((count(&status, "uploaded_objects") >= expected_files).then_some(status))
    })
    .await?;
    assert_eq!(status["enabled"], true, "{status}");
    let backup_files: Vec<_> = drive
        .files()
        .into_iter()
        .filter(|file| file.app_properties.get("rfs_kind").map(String::as_str) == Some("backup"))
        .collect();
    assert_eq!(backup_files.len(), fixtures.len(), "one Drive file per object");
    info!(files = backup_files.len(), "backup complete");

    // Wipe the bucket: the data is gone, the (empty) bucket stays.
    for fixture in &fixtures {
        client.delete_object().bucket(BUCKET).key(fixture.key).send().await?;
    }
    let listing = client.list_objects_v2().bucket(BUCKET).send().await?;
    assert!(listing.contents().is_empty(), "the bucket must be empty before the restore");

    let started = start_restore(&env, json!({ "bucket": BUCKET })).await?;
    assert!(started["state"] == "running" || started["state"] == "completed", "{started}");
    let finished = wait_for_restore_end(&env).await?;
    assert_eq!(finished["state"], "completed", "{finished}");
    assert_eq!(count(&finished, "restored"), expected_files, "{finished}");
    assert_eq!(count(&finished, "failed"), 0, "{finished}");
    let total_bytes: u64 = fixtures.iter().map(|f| u64::try_from(f.body.len()).unwrap_or(0)).sum();
    assert_eq!(count(&finished, "bytes_restored"), total_bytes, "{finished}");
    let rendered = finished.to_string();
    assert!(
        fixtures.iter().all(|f| !rendered.contains(f.key)) && !rendered.contains("PRIVATE KEY"),
        "the restore status must carry counts only: {rendered}"
    );

    for fixture in &fixtures {
        assert_restored(&client, fixture).await?;
    }

    // Restoring again is idempotent: nothing is overwritten unless asked.
    start_restore(&env, json!({ "bucket": BUCKET })).await?;
    let again = wait_for_restore_end(&env).await?;
    assert_eq!(count(&again, "restored"), 0, "{again}");
    assert_eq!(count(&again, "skipped_existing"), expected_files, "{again}");

    // A restore into a bucket that does not exist is refused before any work starts.
    let (status, body) = admin(
        &env,
        Method::POST,
        RESTORE_PATH,
        Some(json!({ "bucket": BUCKET, "target_bucket": "no-such-bucket" })),
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains("RestoreTargetNotFound"), "{body}");
    Ok(())
}

async fn add_drive_tier(env: &RustFSTestEnvironment, drive: &FakeDrive, creds: &str) -> TestResult {
    let (status, body) = admin(
        env,
        Method::PUT,
        "/rustfs/admin/v3/tier",
        Some(json!({
            "type": "gdrive",
            "name": TIER_NAME,
            "gdrive": {
                "name": TIER_NAME,
                "creds": creds,
                "sharedDriveId": drive.drive_id(),
                "folderId": "",
                "prefix": "e2e",
            }
        })),
    )
    .await?;
    if !status.is_success() {
        return Err(format!("adding the Drive tier failed: {status} {body}").into());
    }
    assert!(!body.contains("PRIVATE KEY"), "the tier response must not echo the key");
    Ok(())
}

async fn manual_transition_run(env: &RustFSTestEnvironment) -> TestResult<Value> {
    let path =
        format!("/rustfs/admin/v3/ilm/transition/run?bucket={TIER_BUCKET}&prefix=&tier={TIER_NAME}&dryRun=false&maxObjects=10");
    admin_json(env, Method::POST, &path, None).await
}

/// Environment for a server whose objects can be transitioned to a Drive tier a couple of seconds after
/// they are written.
fn tier_env(drive: &FakeDrive, creds: &str) -> Vec<(String, String)> {
    let mut vars = drive_env(drive, creds);
    vars.extend(
        [
            // Drive file IDs are opaque remote versions, which only an attested fleet may persist.
            ("RUSTFS_TIER_REMOTE_VERSION_STATE_WRITE", "true"),
            ("RUSTFS_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED", "true"),
            // A Days=1 rule is due two seconds after the write.
            ("RUSTFS_SCANNER_CYCLE", "1"),
            ("RUSTFS_ILM_PROCESS_TIME", "1"),
            ("RUSTFS_ILM_DEBUG_DAY_SECS", "2"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string())),
    );
    vars
}

fn cold_body() -> Vec<u8> {
    (0..300_000usize).map(|i| u8::try_from(i % 251).unwrap_or(0)).collect()
}

async fn put_cold_object(client: &Client, key: &str, body: &[u8]) -> TestResult {
    client
        .put_object()
        .bucket(TIER_BUCKET)
        .key(key)
        .body(ByteStream::from(body.to_vec()))
        .content_type("application/x-cold")
        .metadata("owner", "ada")
        .send()
        .await?;
    Ok(())
}

/// Install the TTL rule and wait until `key` is stored on the Drive tier.
async fn transition_to_drive(env: &RustFSTestEnvironment, client: &Client, key: &str) -> TestResult {
    // The TTL helper installs the standard transition rule.
    let rule = admin_json(
        env,
        Method::PUT,
        &format!("/rustfs/admin/v3/backup/lifecycle?bucket={TIER_BUCKET}&tier={TIER_NAME}&days=1"),
        None,
    )
    .await?;
    assert_eq!(rule["result"], "applied", "{rule}");

    wait_for("the object to transition to the Drive tier", || async {
        let report = manual_transition_run(env).await?;
        info!(report = %report, "manual transition run");
        let head = client.head_object().bucket(TIER_BUCKET).key(key).send().await?;
        Ok((head.storage_class().map(|class| class.as_str()) == Some(TIER_NAME)).then_some(()))
    })
    .await
}

#[tokio::test]
async fn ilm_transition_to_drive_keeps_the_object_readable_through_drive() -> TestResult {
    init_logging();
    let drive = start_drive().await?;
    let creds = service_account_json(&drive);
    let mut env = RustFSTestEnvironment::new().await?;
    start_server(&mut env, &tier_env(&drive, &creds)).await?;
    let client = env.create_s3_client();
    add_drive_tier(&env, &drive, &creds).await?;
    env.create_test_bucket(TIER_BUCKET).await?;

    let key = "cold/object.bin";
    let body = cold_body();
    put_cold_object(&client, key, &body).await?;
    transition_to_drive(&env, &client, key).await?;

    // The only data copy is now a tier file in the Shared Drive.
    let tier_files: Vec<_> = drive
        .files()
        .into_iter()
        .filter(|file| file.app_properties.get("rfs_kind").map(String::as_str) == Some("tier") && !file.trashed)
        .collect();
    assert_eq!(tier_files.len(), 1, "exactly one live tier file: {tier_files:?}");
    assert_eq!(tier_files[0].content.len(), body.len());
    assert!(
        !tier_files[0].app_properties.values().any(|v| v.contains("PRIVATE KEY")),
        "no credential reaches Drive"
    );

    // A GET of the transitioned object is served by reading the Drive file.
    drive.clear_journal();
    let got = client.get_object().bucket(TIER_BUCKET).key(key).send().await?;
    let bytes = got.body.collect().await?.into_bytes();
    assert!(
        bytes.as_ref() == body.as_slice(),
        "the bytes read through Drive differ from what was written"
    );
    assert!(
        drive.count(FakeOp::Download) >= 1,
        "the GET must have downloaded the tier file: {:?}",
        drive.journal()
    );

    // A ranged read pulls only the range from Drive.
    let ranged = client
        .get_object()
        .bucket(TIER_BUCKET)
        .key(key)
        .range("bytes=100-199")
        .send()
        .await?;
    assert_eq!(ranged.body.collect().await?.into_bytes().as_ref(), &body[100..200]);
    Ok(())
}

#[tokio::test]
async fn a_transitioned_object_is_restored_from_its_tier_file() -> TestResult {
    const TARGET_BUCKET: &str = "gdrive-restore-target-e2e";
    init_logging();
    let drive = start_drive().await?;
    let creds = service_account_json(&drive);
    let mut env = RustFSTestEnvironment::new().await?;
    let mut vars = tier_env(&drive, &creds);
    vars.push(("RUSTFS_BACKUP_GDRIVE_ENABLE".to_string(), "on".to_string()));
    start_server(&mut env, &vars).await?;
    let client = env.create_s3_client();
    add_drive_tier(&env, &drive, &creds).await?;
    env.create_test_bucket(TIER_BUCKET).await?;
    env.create_test_bucket(TARGET_BUCKET).await?;

    // With the backup paused the object never gets a backup copy, so after the transition the tier
    // file is the only copy and the restore has nowhere else to read from.
    admin_json(&env, Method::POST, "/rustfs/admin/v3/backup/pause", None).await?;
    let key = "cold/object.bin";
    let body = cold_body();
    put_cold_object(&client, key, &body).await?;
    transition_to_drive(&env, &client, key).await?;

    admin_json(&env, Method::POST, "/rustfs/admin/v3/backup/resume", None).await?;
    let linked_id = wait_for("the reconciler to link the tier file to this deployment", || async {
        // A pass already running answers the request with a conflict; the next probe asks again.
        let _ = admin(&env, Method::POST, RECONCILE_PATH, None).await?;
        Ok(drive
            .files()
            .into_iter()
            .find(|file| {
                file.app_properties.get("rfs_kind").map(String::as_str) == Some("tier")
                    && file.app_properties.contains_key("rfs_dep")
                    && !file.trashed
            })
            .map(|file| file.id))
    })
    .await?;
    assert!(
        drive
            .files()
            .iter()
            .all(|file| file.app_properties.get("rfs_kind").map(String::as_str) != Some("backup")),
        "a transitioned object has no backup copy of its data"
    );

    // Restore into a second bucket: deleting the object itself would also schedule its tier file for removal.
    start_restore(&env, json!({ "bucket": TIER_BUCKET, "target_bucket": TARGET_BUCKET })).await?;
    let finished = wait_for_restore_end(&env).await?;
    assert_eq!(finished["state"], "completed", "{finished}");
    assert_eq!(count(&finished, "restored"), 1, "{finished}");
    assert_eq!(count(&finished, "skipped_opaque"), 0, "{finished}");
    assert_eq!(count(&finished, "failed"), 0, "{finished}");
    assert_eq!(count(&finished, "bytes_restored"), u64::try_from(body.len())?, "{finished}");

    let restored = client.get_object().bucket(TARGET_BUCKET).key(key).send().await?;
    assert_eq!(restored.content_type(), Some("application/x-cold"));
    assert_eq!(restored.metadata().and_then(|m| m.get("owner")).map(String::as_str), Some("ada"));
    assert!(
        restored.body.collect().await?.into_bytes().as_ref() == body.as_slice(),
        "the restored bytes differ from what was written"
    );
    let head = client.head_object().bucket(TARGET_BUCKET).key(key).send().await?;
    assert!(
        head.storage_class().is_none_or(|class| class.as_str() != TIER_NAME),
        "the restored copy is local data, not a transitioned stub"
    );
    assert!(
        drive.files().iter().any(|file| file.id == linked_id && !file.trashed),
        "a restore never trashes the tier file"
    );
    Ok(())
}
