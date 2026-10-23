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

//! Backs up one object version.

use crate::budget::DailyBudget;
use crate::error::{BackupError, StoreError};
use crate::layout::{
    DriveLayout, PROP_DELETED_AT, PROP_KEY_HASH, clear_deleted_update, drive_name, file_metadata, key_hash, owns, owns_tier_file,
    tier_link_update,
};
use crate::status::{Action, BackupStatus, Location, StatusRead, classify};
use crate::storage::{BackupStorage, ObjectVersion};
use crate::{EVENT_BACKUP_DROPPED_COPY, LOG_COMPONENT_BACKUP, LOG_SUBSYSTEM_GDRIVE};
use rustfs_gdrive_client::{DriveClient, DriveError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tracing::debug;

/// Result of processing one version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Uploaded {
        bytes: u64,
    },
    TierLinked,
    UpToDate,
    SkippedDeleteMarker,
    SkippedSsec,
    /// The object changed (or vanished) while it was processed; the next pass sees its new state.
    Superseded,
    /// The upload budget is exhausted or Drive refused the daily cap; nothing was uploaded.
    Paused {
        retry_after: Duration,
    },
    /// The Shared Drive item cap is reached; uploads must stop.
    ItemLimit,
}

/// Result of writing the status record.
enum Stamp {
    Recorded,
    /// The store refused the record because the object no longer has the ETag the record names.
    Changed,
}

pub struct Worker<S: BackupStorage> {
    storage: Arc<S>,
    drive: DriveClient,
    layout: Arc<DriveLayout>,
    budget: Arc<DailyBudget>,
    keys: KeyLocks,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// One async mutex per key being processed, dropped again when its last user leaves.
#[derive(Default)]
struct KeyLocks {
    held: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
}

struct KeyGuard<'a> {
    locks: &'a KeyLocks,
    name: String,
    guard: Option<OwnedMutexGuard<()>>,
}

impl KeyLocks {
    async fn lock(&self, bucket: &str, key: &str) -> KeyGuard<'_> {
        // A NUL cannot occur in a bucket name, so the pair maps to one string without collisions.
        let name = format!("{bucket}\0{key}");
        let mutex = {
            let mut held = self.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            held.entry(name.clone()).or_default().clone()
        };
        let guard = mutex.lock_owned().await;
        KeyGuard {
            locks: self,
            name,
            guard: Some(guard),
        }
    }
}

impl Drop for KeyGuard<'_> {
    fn drop(&mut self) {
        // Release first so the count below sees only waiters, then forget the entry when nobody waits.
        drop(self.guard.take());
        let mut held = self.locks.held.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if held.get(&self.name).is_some_and(|mutex| Arc::strong_count(mutex) == 1) {
            held.remove(&self.name);
        }
    }
}

impl<S: BackupStorage> Worker<S> {
    pub fn new(storage: Arc<S>, drive: DriveClient, layout: Arc<DriveLayout>, budget: Arc<DailyBudget>) -> Self {
        Self {
            storage,
            drive,
            layout,
            budget,
            keys: KeyLocks::default(),
        }
    }

    pub async fn process(&self, version: &ObjectVersion) -> Result<Outcome, BackupError> {
        // The reconcile pass and the fast path can reach the same key at once; without this they would
        // each find no Drive copy and upload one.
        let _key = self.keys.lock(&version.bucket, &version.key).await;
        match classify(version) {
            Action::SkipDeleteMarker => Ok(Outcome::SkippedDeleteMarker),
            Action::SkipSsec => Ok(Outcome::SkippedSsec),
            Action::UpToDate => Ok(Outcome::UpToDate),
            Action::LinkTier => self.link_tier(version).await,
            Action::Upload => self.upload(version).await,
        }
    }

    /// A transitioned version keeps a single data copy in its tier: drop any Drive copy (the recorded
    /// one, or an orphan left by a crash between an upload and its stamp), keep the restore metadata on
    /// the tier file, and record the link so the version is not visited again.
    async fn link_tier(&self, version: &ObjectVersion) -> Result<Outcome, BackupError> {
        if !self.is_current(version).await? {
            return Ok(Outcome::Superseded);
        }
        let folder = self.layout.bucket_folder(&self.drive, &version.bucket).await?;
        if let Some(copy) = self.find_existing(version, &folder).await? {
            self.drive.trash(&copy).await?;
            debug!(
                event = EVENT_BACKUP_DROPPED_COPY,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                bucket = %version.bucket,
                "Dropped the Drive copy of a transitioned object"
            );
        }
        self.record_tier_metadata(version).await?;
        Ok(match self.stamp(version, Location::Tier).await? {
            Stamp::Recorded => Outcome::TierLinked,
            Stamp::Changed => Outcome::Superseded,
        })
    }

    /// Write the restore metadata (key, content type, user metadata, tags) onto the Drive file that
    /// holds the transitioned data. A tier that is not Google Drive keeps its own metadata and is left
    /// alone; so is a file that is not this key's tier copy, because its id came from object metadata.
    async fn record_tier_metadata(&self, version: &ObjectVersion) -> Result<(), BackupError> {
        let Some(file_id) = version.tier_remote_version.as_deref() else {
            return Ok(());
        };
        let file = match self.drive.get(file_id).await {
            Ok(file) => file,
            Err(DriveError::NotFound | DriveError::InvalidRequest(_)) => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        if !owns_tier_file(&file, &version.bucket, &version.key) {
            return Ok(());
        }
        match self
            .drive
            .update_properties(&file.id, &tier_link_update(version, self.layout.deployment_id())?)
            .await
        {
            Ok(_) | Err(DriveError::NotFound) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    async fn upload(&self, version: &ObjectVersion) -> Result<Outcome, BackupError> {
        let folder = self.layout.bucket_folder(&self.drive, &version.bucket).await?;
        let existing = self.find_existing(version, &folder).await?;

        let body = match self.storage.open(version).await {
            Ok(body) => body,
            Err(StoreError::NotFound) => return Ok(Outcome::Superseded),
            Err(err) => return Err(err.into()),
        };
        let fresh = &body.version;
        if fresh.etag != version.etag || fresh.transitioned || fresh.delete_marker || fresh.ssec {
            return Ok(Outcome::Superseded);
        }
        let size = fresh.size.ok_or(BackupError::SizeUnknown)?;
        let metadata = file_metadata(fresh)?;
        if let Err(retry_after) = self.budget.try_reserve(size) {
            return Ok(Outcome::Paused { retry_after });
        }

        let uploaded = match &existing {
            // Overwriting in place keeps the Shared Drive item count flat.
            Some(file_id) => self.drive.update_content(file_id, size, body.reader, &metadata).await,
            None => {
                self.drive
                    .upload(&folder, &drive_name(&version.key), size, body.reader, &metadata)
                    .await
            }
        };
        let file = match uploaded {
            Ok(file) => file,
            Err(DriveError::DailyUploadLimit) => {
                return Ok(Outcome::Paused {
                    retry_after: self.budget.pause_until_window_rolls(),
                });
            }
            Err(DriveError::ItemLimit) => return Ok(Outcome::ItemLimit),
            Err(err) => {
                if matches!(err, DriveError::NotFound) {
                    // The bucket folder may have been removed behind our back; resolve it again next time.
                    self.layout.forget(&version.bucket).await;
                }
                return Err(err.into());
            }
        };

        // The key exists again: the copy is live, so it must not stay marked for deletion.
        if file.app_properties.contains_key(PROP_DELETED_AT) {
            self.drive.update_properties(&file.id, &clear_deleted_update()).await?;
        }

        // An overwrite during the upload is harmless (the ETag in the record would not match), but there
        // is no reason to stamp a version that is already stale.
        if !self.is_current(version).await? {
            return Ok(Outcome::Superseded);
        }
        Ok(match self.stamp(version, Location::Drive(file.id)).await? {
            Stamp::Recorded => Outcome::Uploaded { bytes: size },
            // The object was overwritten after the last check; the next pass sees its new state.
            Stamp::Changed => Outcome::Superseded,
        })
    }

    /// The Drive file that already holds this key: the recorded one, else an orphan left by a crash
    /// between an upload and its stamp.
    async fn find_existing(&self, version: &ObjectVersion, folder: &str) -> Result<Option<String>, BackupError> {
        if let StatusRead::Valid(BackupStatus {
            location: Location::Drive(file_id),
            ..
        }) = &version.status
        {
            match self.drive.get(file_id).await {
                Ok(file) if owns(&file, &version.bucket, &version.key, folder) => return Ok(Some(file.id)),
                Ok(_) | Err(DriveError::NotFound) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let found = self
            .drive
            .find_by_property(folder, PROP_KEY_HASH, &key_hash(&version.key))
            .await?;
        Ok(found
            .into_iter()
            .find(|file| owns(file, &version.bucket, &version.key, folder))
            .map(|file| file.id))
    }

    async fn is_current(&self, version: &ObjectVersion) -> Result<bool, BackupError> {
        match self
            .storage
            .stat(&version.bucket, &version.key, version.version_id.as_deref())
            .await
        {
            Ok(now) => Ok(now.etag == version.etag && !now.delete_marker && now.transitioned == version.transitioned),
            Err(StoreError::NotFound) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    async fn stamp(&self, version: &ObjectVersion, location: Location) -> Result<Stamp, BackupError> {
        let status = BackupStatus {
            location,
            etag: version.etag.clone(),
            unix_ts: now_unix(),
        };
        match self.storage.stamp(version, &status.encode()?).await {
            Ok(()) => Ok(Stamp::Recorded),
            Err(StoreError::Changed) => Ok(Stamp::Changed),
            Err(err) => Err(err.into()),
        }
    }
}
