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

//! ECStore facade of the backup service.
//!
//! Every `rustfs_ecstore` symbol the crate uses is imported here, and [`EcStoreBackend`] is the only
//! place that turns ECStore types into the crate's own [`BackupStorage`] view.

use crate::error::StoreError;
use crate::inventory::{InventoryEntry, InventoryError, InventoryPage, classify};
use crate::status::{read_from_metadata, stamp_metadata};
use crate::storage::{
    BackupStorage, LeaderLease, ObjectBody, ObjectVersion, RestoreReader, RestoreWrite, RestoreWriter, WalkReceiver,
};
use async_trait::async_trait;
use http::HeaderMap;
use rustfs_ecstore::api::capacity::is_reserved_or_invalid_bucket;
use rustfs_ecstore::api::config::com::{delete_config, read_config, save_config};
use rustfs_ecstore::api::disk::RUSTFS_META_BUCKET;
use rustfs_ecstore::api::error::{StorageError, is_err_bucket_not_found, is_err_object_not_found, is_err_version_not_found};
use rustfs_ecstore::api::object::{ObjectInfo, ObjectOptions};
use rustfs_ecstore::api::runtime::deployment_id;
use rustfs_ecstore::api::storage::ECStore;
use rustfs_filemeta::TRANSITION_COMPLETE;
use rustfs_lock::{NamespaceLockGuard, NamespaceLockWrapper};
use rustfs_storage_api::{
    BucketOperations, BucketOptions, HTTPPreconditions, ListOperations, NamespaceLocking, ObjectIO, ObjectOperations,
};
use rustfs_utils::http::header_compat::{MINIO_ENCRYPTION_PREFIX, RUSTFS_ENCRYPTION_PREFIX};
use rustfs_utils::http::metadata_compat::{MINIO_INTERNAL_PREFIX, RUSTFS_INTERNAL_PREFIX};
use rustfs_utils::http::{
    AMZ_META_UNENCRYPTED_CONTENT_LENGTH, AMZ_META_UNENCRYPTED_CONTENT_MD5, MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
    SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use time::format_description::well_known::Rfc3339;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const LEADER_LOCK_RESOURCE: &str = "backup-gdrive.lock";
const CURSOR_PREFIX: &str = "config/backup-gdrive/cursor";
/// Prefix of the stand-in identity of an object that has no ETag; such an identity cannot be sent to
/// the store as a condition.
const SYNTHETIC_ETAG_PREFIX: &str = "mt-";
const WALK_CHANNEL_CAPACITY: usize = 256;
/// Standard HTTP headers a restore must give back besides user metadata.
const STANDARD_HEADERS: [&str; 3] = ["cache-control", "content-disposition", "content-language"];
/// Prefixes under which stored metadata names a client-supplied value.
const USER_METADATA_PREFIXES: [&str; 3] = ["x-amz-meta-", "x-rustfs-meta-", "x-minio-meta-"];
const USER_METADATA_PREFIX: &str = "x-amz-meta-";
/// Stored under their own names but served as response headers, never as user metadata.
const RESPONSE_HEADERS: [&str; 4] = ["content-type", "content-encoding", "expires", "etag"];

#[derive(Clone)]
pub struct EcStoreBackend {
    store: Arc<ECStore>,
    restore_writer: Option<Arc<dyn RestoreWriter>>,
}

fn map_error(err: StorageError) -> StoreError {
    if is_err_object_not_found(&err)
        || is_err_version_not_found(&err)
        || matches!(err, StorageError::ConfigNotFound | StorageError::MethodNotAllowed)
    {
        StoreError::NotFound
    } else {
        StoreError::Failed(err.to_string())
    }
}

fn is_ssec(metadata: &std::collections::HashMap<String, String>) -> bool {
    metadata.keys().any(|key| {
        [
            SSEC_ALGORITHM_HEADER,
            SSEC_KEY_HEADER,
            SSEC_KEY_MD5_HEADER,
            MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
        ]
        .iter()
        .any(|ssec_key| key.eq_ignore_ascii_case(ssec_key))
    })
}

/// Whether a stored metadata key is bookkeeping (internal state, encryption envelope, checksums of
/// the plaintext) rather than something a client supplied.
fn is_internal_metadata_key(lower: &str) -> bool {
    [
        RUSTFS_INTERNAL_PREFIX,
        MINIO_INTERNAL_PREFIX,
        RUSTFS_ENCRYPTION_PREFIX,
        MINIO_ENCRYPTION_PREFIX,
        "x-amz-meta-internal-",
    ]
    .iter()
    .any(|prefix| lower.starts_with(prefix))
        || lower.eq_ignore_ascii_case(AMZ_META_UNENCRYPTED_CONTENT_MD5)
        || lower.eq_ignore_ascii_case(AMZ_META_UNENCRYPTED_CONTENT_LENGTH)
}

/// The metadata a client set on an object, as `x-amz-meta-<name>` entries plus the standard content
/// headers. PutObject stores a user value under its bare name (`owner`) and only a reserved-looking one
/// under a prefix, so both forms are user metadata; this mirrors what GetObject reports.
fn client_metadata(metadata: &HashMap<String, String>) -> BTreeMap<String, String> {
    let mut user_metadata = BTreeMap::new();
    for (key, value) in metadata {
        let lower = key.to_ascii_lowercase();
        if is_internal_metadata_key(&lower) {
            continue;
        }
        if STANDARD_HEADERS.contains(&lower.as_str()) {
            user_metadata.insert(lower, value.clone());
        } else if let Some(name) = USER_METADATA_PREFIXES
            .iter()
            .find_map(|prefix| lower.strip_prefix(prefix))
            .filter(|name| !name.is_empty())
        {
            user_metadata.insert(format!("{USER_METADATA_PREFIX}{name}"), value.clone());
        } else if !RESPONSE_HEADERS.contains(&lower.as_str()) && !lower.starts_with("x-amz-") {
            user_metadata.insert(format!("{USER_METADATA_PREFIX}{lower}"), value.clone());
        }
    }
    user_metadata
}

fn to_version(info: &ObjectInfo) -> ObjectVersion {
    let metadata = info.user_defined.as_ref();
    let mod_time_unix = info.mod_time.map(|time| time.unix_timestamp());
    let etag = info
        .etag
        .as_deref()
        .map(|etag| etag.trim_matches('"'))
        .filter(|etag| !etag.is_empty())
        .map(str::to_string)
        // An object without an ETag is identified by its modification time instead.
        .unwrap_or_else(|| format!("{SYNTHETIC_ETAG_PREFIX}{}", info.mod_time.map_or(0, |time| time.unix_timestamp_nanos())));
    let mut user_metadata = client_metadata(metadata);
    if let Some(encoding) = &info.content_encoding {
        user_metadata.insert("content-encoding".to_string(), encoding.clone());
    }
    ObjectVersion {
        bucket: info.bucket.clone(),
        key: info.name.clone(),
        version_id: info.version_id.filter(|id| !id.is_nil()).map(|id| id.to_string()),
        etag,
        size: info.get_actual_size().ok().and_then(|size| u64::try_from(size).ok()),
        mod_time_unix,
        content_type: info.content_type.clone(),
        user_metadata,
        tags: info.user_tags.as_ref().clone(),
        delete_marker: info.delete_marker,
        transitioned: info.transitioned_object.status == TRANSITION_COMPLETE,
        tier_remote_version: Some(info.transitioned_object.version_id.clone()).filter(|id| !id.is_empty()),
        ssec: is_ssec(metadata),
        status: read_from_metadata(metadata),
    }
}

fn inventory_error(err: &StorageError) -> InventoryError {
    if is_err_bucket_not_found(err) {
        InventoryError::NoSuchBucket
    } else {
        InventoryError::Failed
    }
}

/// The inventory row of a listed version; directory placeholders and delete markers have none.
fn inventory_entry(info: &ObjectInfo) -> Option<InventoryEntry> {
    if info.is_dir || info.delete_marker {
        return None;
    }
    let version = to_version(info);
    let classification = classify(&version, Some(info.transitioned_object.tier.as_str()));
    let etag = info
        .etag
        .as_deref()
        .map(|etag| etag.trim_matches('"'))
        .unwrap_or_default()
        .to_string();
    Some(InventoryEntry {
        key: info.name.clone(),
        version_id: version.version_id.clone(),
        size: version.size.or_else(|| u64::try_from(info.size).ok()),
        etag,
        last_modified: info
            .mod_time
            .and_then(|time| time.replace_nanosecond(0).ok())
            .and_then(|time| time.to_offset(time::UtcOffset::UTC).format(&Rfc3339).ok()),
        classification,
    })
}

fn version_options(version_id: Option<&str>) -> ObjectOptions {
    ObjectOptions {
        version_id: version_id.map(str::to_string),
        // An internal read must not queue repairs.
        suppress_read_repair: true,
        ..ObjectOptions::default()
    }
}

fn cursor_path(bucket: &str) -> String {
    format!("{CURSOR_PREFIX}/{bucket}.bin")
}

impl EcStoreBackend {
    pub fn new(store: Arc<ECStore>) -> Self {
        Self {
            store,
            restore_writer: None,
        }
    }

    /// Route restored objects through `writer`. Without one, a restore write fails instead of
    /// bypassing the server's PutObject policy.
    pub fn with_restore_writer(mut self, writer: Arc<dyn RestoreWriter>) -> Self {
        self.restore_writer = Some(writer);
        self
    }

    /// The deployment this node belongs to; `None` until the store has loaded its format.
    pub fn deployment_id() -> Option<String> {
        deployment_id()
    }

    /// One page of the latest version of each key under `prefix`, in key order, strictly after `marker`.
    /// Delete markers are skipped. `max_keys` counts listed keys, so a page can hold fewer entries.
    pub async fn inventory_page(
        &self,
        bucket: &str,
        prefix: &str,
        marker: Option<&str>,
        max_keys: u16,
    ) -> Result<InventoryPage, InventoryError> {
        // Internal and malformed bucket names are not buckets a caller can inspect.
        if is_reserved_or_invalid_bucket(bucket, false) {
            return Err(InventoryError::NoSuchBucket);
        }
        // Listing a missing bucket yields an empty page, so ask for the bucket first.
        self.store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .map_err(|err| inventory_error(&err))?;
        let listing = self
            .store
            .clone()
            .list_objects_v2(
                bucket,
                prefix,
                None,
                None,
                i32::from(max_keys),
                false,
                marker.filter(|marker| !marker.is_empty()).map(str::to_string),
                false,
            )
            .await
            .map_err(|err| inventory_error(&err))?;
        let next_marker = listing
            .is_truncated
            .then(|| listing.objects.last().map(|info| info.name.clone()))
            .flatten();
        let entries = listing.objects.iter().filter_map(inventory_entry).collect();
        Ok(InventoryPage {
            entries,
            truncated: next_marker.is_some(),
            next_marker,
        })
    }

    /// Token cancelled when the background services shut down.
    pub fn background_cancel_token(&self) -> Option<CancellationToken> {
        self.store.background_cancel_token()
    }
}

struct EcStoreLease {
    guard: NamespaceLockGuard,
    /// Keeps the lock's namespace alive for as long as the guard is held.
    _lock: NamespaceLockWrapper,
}

impl LeaderLease for EcStoreLease {
    fn is_lost(&self) -> bool {
        self.guard.is_lock_lost()
    }
}

#[async_trait]
impl BackupStorage for EcStoreBackend {
    async fn list_buckets(&self) -> Result<Vec<String>, StoreError> {
        let buckets = self.store.list_bucket(&BucketOptions::default()).await.map_err(map_error)?;
        Ok(buckets
            .into_iter()
            .map(|bucket| bucket.name)
            .filter(|name| !is_reserved_or_invalid_bucket(name, false))
            .collect())
    }

    async fn walk_latest(
        &self,
        bucket: &str,
        marker: Option<String>,
        cancel: CancellationToken,
    ) -> Result<WalkReceiver, StoreError> {
        // `ECStore::walk` includes the marker key itself; the trait promises entries strictly after it.
        let resume_after = marker.clone();
        let (raw_tx, mut raw_rx) = mpsc::channel(WALK_CHANNEL_CAPACITY);
        let (out_tx, out_rx) = mpsc::channel(WALK_CHANNEL_CAPACITY);
        type WalkOptions = <ECStore as ListOperations>::WalkOptions;
        let options = WalkOptions {
            latest_only: true,
            marker,
            ..Default::default()
        };
        let store = self.store.clone();
        let walk_bucket = bucket.to_string();
        let walk_cancel = cancel.clone();
        let walk = tokio::spawn(async move { store.walk(walk_cancel, &walk_bucket, "", raw_tx, options).await });

        tokio::spawn(async move {
            while let Some(entry) = raw_rx.recv().await {
                let item = match (entry.err, entry.item) {
                    (Some(err), _) => Err(map_error(err)),
                    (None, Some(info)) if info.is_dir || resume_after.as_deref() == Some(info.name.as_str()) => continue,
                    (None, Some(info)) => Ok(to_version(&info)),
                    (None, None) => continue,
                };
                if out_tx.send(item).await.is_err() {
                    // The consumer stopped listening; end the walk.
                    cancel.cancel();
                    break;
                }
            }
            drop(raw_rx);
            match walk.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) if !cancel.is_cancelled() => {
                    // Receivers that already dropped the stream do not need the failure.
                    let _ = out_tx.send(Err(map_error(err))).await;
                }
                Ok(Err(_)) => {}
                Err(join_err) if !cancel.is_cancelled() => {
                    let _ = out_tx.send(Err(StoreError::Failed(join_err.to_string()))).await;
                }
                Err(_) => {}
            }
        });
        Ok(out_rx)
    }

    async fn stat(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<ObjectVersion, StoreError> {
        let info = self
            .store
            .get_object_info(bucket, key, &version_options(version_id))
            .await
            .map_err(map_error)?;
        if info.delete_marker {
            return Err(StoreError::NotFound);
        }
        Ok(to_version(&info))
    }

    async fn open(&self, version: &ObjectVersion) -> Result<ObjectBody, StoreError> {
        let reader = self
            .store
            .get_object_reader(
                &version.bucket,
                &version.key,
                None,
                HeaderMap::new(),
                &version_options(version.version_id.as_deref()),
            )
            .await
            .map_err(map_error)?;
        Ok(ObjectBody {
            version: to_version(&reader.object_info),
            reader: reader.stream,
        })
    }

    async fn stamp(&self, version: &ObjectVersion, status_value: &str) -> Result<(), StoreError> {
        // The write lock inside `put_object_metadata` makes this compare-and-set: a PUT that landed after
        // the version was read changes the ETag, so the record is refused instead of stamped on new content.
        let http_preconditions = (!version.etag.starts_with(SYNTHETIC_ETAG_PREFIX)).then(|| HTTPPreconditions {
            if_match: Some(version.etag.clone()),
            ..HTTPPreconditions::default()
        });
        let options = ObjectOptions {
            version_id: version.version_id.clone(),
            eval_metadata: Some(stamp_metadata(status_value)),
            http_preconditions,
            ..ObjectOptions::default()
        };
        self.store
            .put_object_metadata(&version.bucket, &version.key, &options)
            .await
            .map_err(|err| match err {
                StorageError::PreconditionFailed => StoreError::Changed,
                other => map_error(other),
            })?;
        Ok(())
    }

    async fn put_restored(&self, write: &RestoreWrite, reader: RestoreReader) -> Result<(), StoreError> {
        match &self.restore_writer {
            Some(writer) => writer.put(write, reader).await,
            None => Err(StoreError::Failed("no restore writer is installed".to_string())),
        }
    }

    async fn load_cursor(&self, bucket: &str) -> Result<Option<Vec<u8>>, StoreError> {
        match read_config(self.store.clone(), &cursor_path(bucket)).await {
            Ok(data) => Ok(Some(data)),
            Err(err) => match map_error(err) {
                StoreError::NotFound => Ok(None),
                other => Err(other),
            },
        }
    }

    async fn save_cursor(&self, bucket: &str, data: Vec<u8>) -> Result<(), StoreError> {
        save_config(self.store.clone(), &cursor_path(bucket), data)
            .await
            .map_err(map_error)
    }

    async fn clear_cursor(&self, bucket: &str) -> Result<(), StoreError> {
        match delete_config(self.store.clone(), &cursor_path(bucket)).await {
            Ok(()) => Ok(()),
            Err(err) => match map_error(err) {
                StoreError::NotFound => Ok(()),
                other => Err(other),
            },
        }
    }

    async fn acquire_leader(&self, timeout: Duration) -> Result<Option<Box<dyn LeaderLease>>, StoreError> {
        let lock = self
            .store
            .new_ns_lock(RUSTFS_META_BUCKET, LEADER_LOCK_RESOURCE)
            .await
            .map_err(map_error)?;
        // Contention is the normal state on every node but the leader, so the acquire is quiet.
        match lock.get_write_lock_quiet(timeout).await {
            Ok(guard) => Ok(Some(Box::new(EcStoreLease { guard, _lock: lock }))),
            Err(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. }) => Ok(None),
            Err(err) => Err(StoreError::Failed(err.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    #[test]
    fn user_metadata_is_found_under_its_bare_name_and_under_every_prefix() {
        let metadata = client_metadata(&stored(&[
            ("owner", "ada"),
            ("X-Amz-Meta-Camera", "x100"),
            ("x-minio-meta-legacy", "1"),
            ("x-amz-meta-x-amz-reserved-looking", "kept"),
            ("cache-control", "max-age=60"),
            ("Content-Language", "en"),
        ]));
        assert_eq!(
            metadata,
            BTreeMap::from([
                ("x-amz-meta-owner".to_string(), "ada".to_string()),
                ("x-amz-meta-camera".to_string(), "x100".to_string()),
                ("x-amz-meta-legacy".to_string(), "1".to_string()),
                ("x-amz-meta-x-amz-reserved-looking".to_string(), "kept".to_string()),
                ("cache-control".to_string(), "max-age=60".to_string()),
                ("content-language".to_string(), "en".to_string()),
            ])
        );
    }

    #[test]
    fn bookkeeping_and_response_headers_are_not_user_metadata() {
        let metadata = client_metadata(&stored(&[
            ("content-type", "text/plain"),
            ("content-encoding", "gzip"),
            ("etag", "abc"),
            ("expires", "Wed, 21 Oct 2026 07:28:00 GMT"),
            ("x-amz-tagging", "a=b"),
            ("x-amz-server-side-encryption", "AES256"),
            ("x-amz-storage-class", "STANDARD"),
            ("x-rustfs-internal-replication-status", "COMPLETED"),
            ("x-minio-internal-actual-size", "5"),
            ("x-rustfs-encryption-iv", "AAAA"),
            ("x-amz-meta-internal-seal", "AAAA"),
            (AMZ_META_UNENCRYPTED_CONTENT_MD5, "00"),
            (AMZ_META_UNENCRYPTED_CONTENT_LENGTH, "5"),
            ("x-amz-meta-", "empty name"),
        ]));
        assert!(metadata.is_empty(), "{metadata:?}");
    }
}

#[cfg(test)]
mod inventory_tests {
    use super::*;
    use crate::inventory::{BackupState, ObjectLocation};
    use crate::status::{BackupStatus, Location};

    fn info(name: &str) -> ObjectInfo {
        ObjectInfo {
            bucket: "photos".to_string(),
            name: name.to_string(),
            etag: Some("\"e1\"".to_string()),
            size: 12,
            ..Default::default()
        }
    }

    #[test]
    fn delete_markers_and_directory_placeholders_have_no_row() {
        let mut marker = info("gone.txt");
        marker.delete_marker = true;
        assert_eq!(inventory_entry(&marker), None);
        let mut dir = info("folder/");
        dir.is_dir = true;
        assert_eq!(inventory_entry(&dir), None);
    }

    #[test]
    fn a_plain_object_is_local_without_a_record() {
        let entry = inventory_entry(&info("a.jpg")).expect("a plain object has a row");
        assert_eq!((entry.key.as_str(), entry.etag.as_str(), entry.size), ("a.jpg", "e1", Some(12)));
        assert_eq!(entry.version_id, None);
        assert_eq!(entry.classification.location, ObjectLocation::Local);
        assert_eq!(entry.classification.backup_state, BackupState::None);
    }

    #[test]
    fn a_stamped_object_is_local_and_drive() {
        let mut stamped = info("a.jpg");
        let value = BackupStatus {
            location: Location::Drive("1AbC".to_string()),
            etag: "e1".to_string(),
            unix_ts: 42,
        }
        .encode()
        .expect("record encodes");
        stamped.user_defined = Arc::new(stamp_metadata(&value));
        let entry = inventory_entry(&stamped).expect("a stamped object has a row");
        assert_eq!(entry.classification.location, ObjectLocation::LocalAndDrive);
        assert_eq!(entry.classification.drive_file_id.as_deref(), Some("1AbC"));
        assert_eq!(entry.classification.backed_up_at, Some(42));
    }

    #[test]
    fn a_transitioned_object_is_drive_with_its_tier() {
        let mut moved = info("big.bin");
        moved.transitioned_object.status = TRANSITION_COMPLETE.to_string();
        moved.transitioned_object.tier = "COLD-DRIVE".to_string();
        moved.transitioned_object.version_id = "1TierFile".to_string();
        let entry = inventory_entry(&moved).expect("a transitioned object has a row");
        assert_eq!(entry.classification.location, ObjectLocation::Drive);
        assert_eq!(entry.classification.backup_state, BackupState::Tier);
        assert_eq!(entry.classification.tier.as_deref(), Some("COLD-DRIVE"));
        assert_eq!(entry.classification.drive_file_id.as_deref(), Some("1TierFile"));
    }
}
