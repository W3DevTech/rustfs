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

//! End-to-end ILM transition against a Google Drive tier served by `FakeDrive`: a real erasure-coded
//! object is transitioned (behind the opaque-remote-version fleet gate), read back through the tier
//! with full and ranged GETs, and its recorded remote file is trashed by the tier sweeper. Without
//! the gate, or with a Drive outage during the upload, the object must stay local and readable.

use super::{HTTPRangeSpec, HeaderMap, MakeBucketOptions, ObjectOptions, PutObjReader, SetDisks, Uuid};
use crate::bucket::lifecycle::lifecycle::{TRANSITION_COMPLETE, TRANSITION_PENDING, TransitionOptions};
use crate::bucket::lifecycle::tier_sweeper::{
    RemoteTierDeleteOutcome, delete_object_from_remote_tier_idempotent_with_manager_and_identity,
};
use crate::ecstore_validation_blackbox::make_local_set_disks;
use crate::object_api::WriteCompletion;
use crate::services::tier::tier::TierConfigMgr;
use crate::services::tier::tier_config::{TierConfig, TierGDrive, TierType};
use crate::services::tier::warm_backend_gdrive::WarmBackendGDrive;
use crate::storage_api_contracts::bucket::BucketOperations;
use crate::storage_api_contracts::object::{ObjectIO as _, ObjectOperations as _};
use rustfs_gdrive_client::FOLDER_MIME_TYPE;
use rustfs_gdrive_client::fake_drive::{FakeDrive, FakeFileView, FakeOp, Fault, FaultKind};
use std::path::Path;
use tokio::io::AsyncReadExt;

fn payload() -> Vec<u8> {
    (0..1024 * 1024)
        .map(|i| u8::try_from((i * 131 + 17) % 251).expect("value below 251 fits in u8"))
        .collect()
}

/// Registers a Drive tier backed by `drive` in the set's own tier manager.
async fn register_gdrive_tier(set_disks: &SetDisks, drive: &FakeDrive, tier_name: &str) {
    let conf = TierGDrive {
        name: tier_name.to_string(),
        creds: String::new(),
        shared_drive_id: drive.drive_id().to_string(),
        folder_id: String::new(),
        prefix: "e2e".to_string(),
    };
    let backend = WarmBackendGDrive::from_client(drive.client().expect("fake drive client"), &conf, tier_name)
        .expect("Drive backend over the fake drive");
    let handle = set_disks.instance_ctx().tier_config_mgr();
    handle.write().await.tiers.insert(
        tier_name.to_string(),
        TierConfig {
            version: "v1".to_string(),
            tier_type: TierType::GDrive,
            name: tier_name.to_string(),
            gdrive: Some(conf),
            ..Default::default()
        },
    );
    TierConfigMgr::install_test_driver_in(&handle, tier_name, Box::new(backend))
        .await
        .expect("Drive tier driver should install");
}

async fn put_source(set_disks: &SetDisks, bucket: &str, object: &str, body: Vec<u8>) -> crate::object_api::ObjectInfo {
    set_disks
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket should be created");
    let mut reader = PutObjReader::from_vec(body);
    set_disks
        .put_object(
            bucket,
            object,
            &mut reader,
            &ObjectOptions {
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("source object should be written")
}

fn transition_options(tier: &str, original: &crate::object_api::ObjectInfo) -> ObjectOptions {
    ObjectOptions {
        transition: TransitionOptions {
            status: TRANSITION_PENDING.to_string(),
            tier: tier.to_string(),
            etag: original.etag.clone().expect("source ETag should be present"),
            ..Default::default()
        },
        version_id: original.version_id.map(|version| version.to_string()),
        mod_time: original.mod_time,
        ..Default::default()
    }
}

async fn read_object(set_disks: &SetDisks, bucket: &str, object: &str, range: Option<HTTPRangeSpec>) -> std::io::Result<Vec<u8>> {
    let mut reader = set_disks
        .get_object_reader(bucket, object, range, HeaderMap::new(), &ObjectOptions::default())
        .await
        .map_err(std::io::Error::other)?;
    let mut out = Vec::new();
    reader.stream.read_to_end(&mut out).await?;
    Ok(out)
}

/// Erasure shard files of `object` (`part.N`) under every drive of the set.
fn local_part_files(dirs: &[tempfile::TempDir], bucket: &str, object: &str) -> usize {
    fn count(dir: &Path) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    count(&path)
                } else {
                    usize::from(entry.file_name().to_string_lossy().starts_with("part."))
                }
            })
            .sum()
    }
    dirs.iter().map(|dir| count(&dir.path().join(bucket).join(object))).sum()
}

fn live_data_files(drive: &FakeDrive) -> Vec<FakeFileView> {
    drive
        .files()
        .into_iter()
        .filter(|file| file.mime_type != FOLDER_MIME_TYPE && !file.trashed)
        .collect()
}

/// Drive file IDs are opaque remote versions, so persisting one needs the operator-attested fleet
/// capability gate: both env opt-ins plus a current fleet proof.
async fn with_remote_version_gate<F: std::future::Future>(future: F) -> F::Output {
    let _proof =
        crate::services::notification_sys::install_remote_version_state_fleet_proof_for_test("object-transaction-fencing-test");
    temp_env::async_with_vars(
        [
            (rustfs_config::ENV_TIER_REMOTE_VERSION_STATE_WRITE, Some("true")),
            (rustfs_config::ENV_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED, Some("true")),
        ],
        future,
    )
    .await
}

#[tokio::test]
#[serial_test::serial(storage_class_env)]
async fn gdrive_tier_transition_serves_reads_and_trashes_the_file_on_delete() {
    with_remote_version_gate(transition_read_and_delete_flow()).await;
}

async fn transition_read_and_delete_flow() {
    let (dirs, set_disks) = make_local_set_disks(4, 2).await;
    let drive = FakeDrive::start().await.expect("start fake drive");
    let (bucket, object) = ("gdrive-transition-bucket", "photos/2024/cat.bin");
    let body = payload();
    let original = put_source(&set_disks, bucket, object, body.clone()).await;
    assert!(
        local_part_files(&dirs, bucket, object) > 0,
        "the source must hold local shards before transition"
    );

    let tier_name = format!("DRIVE{}", &Uuid::new_v4().simple().to_string()[..8]).to_uppercase();
    register_gdrive_tier(&set_disks, &drive, &tier_name).await;
    set_disks
        .transition_object(bucket, object, &transition_options(&tier_name, &original))
        .await
        .expect("transition to the Drive tier should succeed");

    // The Drive file is the only data copy: local shards are gone and the file holds the exact bytes.
    let info = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("transitioned metadata should stay readable");
    assert_eq!(info.transitioned_object.status, TRANSITION_COMPLETE);
    assert_eq!(info.transitioned_object.tier, tier_name);
    assert_eq!(local_part_files(&dirs, bucket, object), 0, "transition must release the local shards");
    let stored = live_data_files(&drive);
    assert_eq!(stored.len(), 1, "exactly one Drive file must back the transitioned object");
    let file = &stored[0];
    assert_eq!(file.content.as_ref(), body.as_slice());
    assert_eq!(info.transitioned_object.version_id, file.id, "the remote version is the Drive file ID");
    assert_eq!(info.transitioned_object.name, file.name.replace("%2F", "/"));
    assert_eq!(file.app_properties.get("rfs_kind").map(String::as_str), Some("tier"));
    assert_eq!(
        file.app_properties.get("rfs_b").map(String::as_str),
        Some(bucket),
        "the source bucket is recorded for DR"
    );

    // Whole-object and ranged GETs stream from Drive.
    assert_eq!(
        read_object(&set_disks, bucket, object, None)
            .await
            .expect("full GET from the tier"),
        body
    );
    let ranged = read_object(
        &set_disks,
        bucket,
        object,
        Some(HTTPRangeSpec {
            is_suffix_length: false,
            start: 1_000,
            end: 4_999,
        }),
    )
    .await
    .expect("ranged GET from the tier");
    assert_eq!(ranged, body[1_000..5_000], "the range must be served from the Drive file");
    let suffix = read_object(
        &set_disks,
        bucket,
        object,
        Some(HTTPRangeSpec {
            is_suffix_length: true,
            start: -300,
            end: -1,
        }),
    )
    .await
    .expect("suffix-range GET from the tier");
    assert_eq!(suffix, body[body.len() - 300..]);

    // Deleting or expiring the object hands its remote file to the tier sweeper, which must trash
    // (not purge) it. DeleteObject itself needs the bucket-metadata system of a full store, so this
    // drives the sweeper entry point that free-version cleanup uses, with the recorded remote tuple.
    let remote_object = info.transitioned_object.name.clone();
    let remote_version = info.transitioned_object.version_id.clone();
    assert_eq!(drive.file(&file.id).map(|file| file.trashed), Some(false));
    let handle = set_disks.instance_ctx().tier_config_mgr();
    let lease = TierConfigMgr::acquire_operation_lease(&handle, &tier_name)
        .await
        .expect("tier lease for the sweeper");
    let identity = lease.backend_identity();
    drop(lease);
    let outcome = delete_object_from_remote_tier_idempotent_with_manager_and_identity(
        &remote_object,
        &remote_version,
        &tier_name,
        identity,
        &handle,
        true,
    )
    .await
    .expect("the sweeper should delete the remote object");
    assert_eq!(outcome, RemoteTierDeleteOutcome::Deleted);
    let trashed = drive
        .file(&file.id)
        .expect("a trashed file is kept for the Shared Drive retention window");
    assert!(trashed.trashed, "the Drive file must be trashed after the object is deleted");
    assert_eq!(trashed.content.as_ref(), body.as_slice(), "trashing must not destroy the bytes");
    assert!(live_data_files(&drive).is_empty());
}

/// Without the fleet gate the opaque Drive file ID cannot be persisted: the transition must refuse,
/// keep the object local, and not leave a live Drive file behind.
#[tokio::test]
#[serial_test::serial(storage_class_env)]
async fn a_drive_tier_without_the_fleet_gate_refuses_to_transition_and_leaves_no_live_file() {
    let (dirs, set_disks) = make_local_set_disks(4, 2).await;
    let drive = FakeDrive::start().await.expect("start fake drive");
    let (bucket, object) = ("gdrive-ungated-bucket", "ledger.bin");
    let body = payload();
    let original = put_source(&set_disks, bucket, object, body.clone()).await;

    let tier_name = format!("DRIVE{}", &Uuid::new_v4().simple().to_string()[..8]).to_uppercase();
    register_gdrive_tier(&set_disks, &drive, &tier_name).await;
    let local_before = local_part_files(&dirs, bucket, object);
    let err = set_disks
        .transition_object(bucket, object, &transition_options(&tier_name, &original))
        .await
        .expect_err("an opaque remote version must be refused while the fleet gate is closed");
    assert!(err.to_string().contains("fleet capability gate"), "{err}");

    let info = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("the object must remain readable");
    assert_ne!(info.transitioned_object.status, TRANSITION_COMPLETE);
    assert_eq!(local_part_files(&dirs, bucket, object), local_before, "no local shard may be released");
    assert_eq!(read_object(&set_disks, bucket, object, None).await.expect("local GET"), body);
    assert!(
        live_data_files(&drive).is_empty(),
        "the rejected upload must be trashed, not left as a live Drive file"
    );
}

#[tokio::test]
#[serial_test::serial(storage_class_env)]
async fn a_drive_outage_during_transition_leaves_the_object_local_and_readable() {
    with_remote_version_gate(outage_flow()).await;
}

async fn outage_flow() {
    let (dirs, set_disks) = make_local_set_disks(4, 2).await;
    let drive = FakeDrive::start().await.expect("start fake drive");
    let (bucket, object) = ("gdrive-outage-bucket", "report.bin");
    let body = payload();
    let original = put_source(&set_disks, bucket, object, body.clone()).await;

    let tier_name = format!("DRIVE{}", &Uuid::new_v4().simple().to_string()[..8]).to_uppercase();
    register_gdrive_tier(&set_disks, &drive, &tier_name).await;
    for op in [FakeOp::UploadSimple, FakeOp::UploadStart, FakeOp::UploadChunk] {
        drive.inject(Fault::new(
            op,
            u32::MAX,
            FaultKind::Status {
                status: 503,
                reason: "backendError",
            },
        ));
    }

    let local_before = local_part_files(&dirs, bucket, object);
    assert!(local_before > 0);
    set_disks
        .transition_object(bucket, object, &transition_options(&tier_name, &original))
        .await
        .expect_err("a persistent Drive 5xx must fail the transition");

    let info = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("the object must remain readable after a failed transition");
    assert_ne!(
        info.transitioned_object.status, TRANSITION_COMPLETE,
        "a failed upload must not mark the object transitioned"
    );
    assert_eq!(local_part_files(&dirs, bucket, object), local_before, "no local shard may be released");
    assert_eq!(
        read_object(&set_disks, bucket, object, None)
            .await
            .expect("GET after the failed transition"),
        body
    );
    assert!(live_data_files(&drive).is_empty(), "the failed upload must not leave a Drive data file");
}
