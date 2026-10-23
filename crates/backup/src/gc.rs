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

//! Delete handling: mark the Drive copy of a deleted object, and trash it once the retention elapses.
//!
//! Deleting an object never deletes its backup right away. The copy is first marked with
//! `rfs_deleted_at`; a leader-only sweep trashes it when the mark is older than the retention. The
//! sweep also marks copies whose key is gone without a hint (prefix deletes, expiry, missed hints) and
//! clears the mark of a key that exists again, so no hint is needed for correctness. A destructive step
//! re-reads the local object right before it acts.

use crate::error::{BackupError, StoreError};
use crate::layout::{
    DriveLayout, PROP_KEY_HASH, clear_deleted_update, decode_blob, deleted_at, key_hash, mark_deleted_update, owns,
};
use crate::reconciler::CycleEnd;
use crate::stats::BackupStats;
use crate::storage::{BackupStorage, LeaderLease};
use crate::{EVENT_BACKUP_GC_FILE_FAILED, LOG_COMPONENT_BACKUP, LOG_SUBSYSTEM_GDRIVE};
use rustfs_gdrive_client::{DriveClient, DriveError, DriveFile};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;
use tracing::debug;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    pub buckets: usize,
    pub scanned: u64,
    pub marked: u64,
    pub cleared: u64,
    pub trashed: u64,
    pub failed: u64,
    pub end: CycleEnd,
}

pub struct Collector<S: BackupStorage> {
    storage: Arc<S>,
    drive: DriveClient,
    layout: Arc<DriveLayout>,
    stats: Arc<BackupStats>,
    retention: Duration,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

impl<S: BackupStorage> Collector<S> {
    pub fn new(
        storage: Arc<S>,
        drive: DriveClient,
        layout: Arc<DriveLayout>,
        stats: Arc<BackupStats>,
        retention: Duration,
    ) -> Self {
        Self {
            storage,
            drive,
            layout,
            stats,
            retention,
        }
    }

    /// Start the retention clock on the backup copy of `key`. Returns how many copies were newly marked.
    /// Copies that are already marked keep their original mark.
    pub async fn mark_deleted(&self, bucket: &str, key: &str) -> Result<u64, BackupError> {
        let folder = self.layout.bucket_folder(&self.drive, bucket).await?;
        let copies = self.drive.find_by_property(&folder, PROP_KEY_HASH, &key_hash(key)).await?;
        let mut marked = 0;
        for file in copies.iter().filter(|file| owns(file, bucket, key, &folder)) {
            if deleted_at(file).is_some() {
                continue;
            }
            match self.drive.update_properties(&file.id, &mark_deleted_update(now_unix())).await {
                Ok(_) => marked += 1,
                // Trashed or removed in the meantime: nothing is left to mark.
                Err(DriveError::NotFound) => {}
                Err(err) => return Err(err.into()),
            }
        }
        self.stats.record_marked_deleted(marked);
        Ok(marked)
    }

    /// One sweep over `buckets`. The caller holds `lease`; the sweep stops as soon as it is lost.
    pub async fn sweep(
        &self,
        buckets: &[String],
        lease: &dyn LeaderLease,
        cancel: &CancellationToken,
    ) -> Result<GcReport, BackupError> {
        let mut report = GcReport {
            buckets: buckets.len(),
            ..GcReport::default()
        };
        for bucket in buckets {
            match self.sweep_bucket(bucket, lease, cancel, &mut report).await {
                Ok(None) => {}
                Ok(Some(end)) => {
                    report.end = end;
                    break;
                }
                Err(err) if err.is_systemic() => {
                    report.end = CycleEnd::Aborted { class: err.class() };
                    break;
                }
                Err(err) => {
                    report.failed += 1;
                    self.stats.record_failure(err.class());
                    debug!(
                        event = EVENT_BACKUP_GC_FILE_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        class = err.class(),
                        "Backup could not sweep a bucket folder"
                    );
                }
            }
        }
        self.stats.record_gc_sweep();
        Ok(report)
    }

    async fn sweep_bucket(
        &self,
        bucket: &str,
        lease: &dyn LeaderLease,
        cancel: &CancellationToken,
        report: &mut GcReport,
    ) -> Result<Option<CycleEnd>, BackupError> {
        let folder = self.layout.bucket_folder(&self.drive, bucket).await?;
        let mut token: Option<String> = None;
        loop {
            if cancel.is_cancelled() {
                return Ok(Some(CycleEnd::Cancelled));
            }
            if lease.is_lost() {
                return Ok(Some(CycleEnd::LeaseLost));
            }
            let page = self.drive.list_children(&folder, token.as_deref()).await?;
            for file in &page.files {
                if lease.is_lost() {
                    return Ok(Some(CycleEnd::LeaseLost));
                }
                if let Err(err) = self.visit(bucket, &folder, file, report).await {
                    if err.is_systemic() {
                        return Err(err);
                    }
                    report.failed += 1;
                    self.stats.record_failure(err.class());
                    debug!(
                        event = EVENT_BACKUP_GC_FILE_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        class = err.class(),
                        "Backup could not collect a Drive copy; the next sweep retries it"
                    );
                }
            }
            match page.next_page_token {
                Some(next) if !next.is_empty() => token = Some(next),
                _ => return Ok(None),
            }
        }
    }

    async fn visit(&self, bucket: &str, folder: &str, file: &DriveFile, report: &mut GcReport) -> Result<(), BackupError> {
        // The key comes from the file's own metadata blob; a file that does not carry a blob matching its
        // lookup hash is not a copy this service made, and is left alone.
        let Ok(meta) = decode_blob(&file.properties) else {
            return Ok(());
        };
        if !owns(file, bucket, &meta.key, folder) {
            return Ok(());
        }
        report.scanned += 1;
        let exists = match self.storage.stat(bucket, &meta.key, None).await {
            Ok(_) => true,
            Err(StoreError::NotFound) => false,
            Err(err) => return Err(err.into()),
        };
        let marked_at = deleted_at(file);
        match (exists, marked_at) {
            (true, None) => {}
            (true, Some(_)) => {
                self.drive.update_properties(&file.id, &clear_deleted_update()).await?;
                report.cleared += 1;
            }
            (false, None) => {
                self.drive
                    .update_properties(&file.id, &mark_deleted_update(now_unix()))
                    .await?;
                report.marked += 1;
                self.stats.record_marked_deleted(1);
            }
            (false, Some(since)) => {
                if now_unix().saturating_sub(since) >= self.retention.as_secs() {
                    self.drive.trash(&file.id).await?;
                    report.trashed += 1;
                    self.stats.record_trashed_deleted();
                }
            }
        }
        Ok(())
    }
}
