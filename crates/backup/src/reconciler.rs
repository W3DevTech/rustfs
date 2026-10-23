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

//! Leader-only reconcile pass: walk the configured buckets and back up every version whose status
//! record is missing or stale.
//!
//! The pass is the correctness path. It holds the cluster-wide backup lock for its whole duration and
//! checks `is_lost` before every batch, so two nodes never upload concurrently. A per-bucket cursor
//! (the last key whose batch completed) lets a restarted pass resume where it stopped; a pass that
//! reaches the end of a bucket clears the cursor so the next pass re-walks it from the start.

use crate::config::BucketSelector;
use crate::error::BackupError;
use crate::stats::BackupStats;
use crate::status::{Action, classify};
use crate::storage::{BackupStorage, LeaderLease, ObjectVersion};
use crate::worker::{Outcome, Worker};
use crate::{
    EVENT_BACKUP_BUCKET_FAILED, EVENT_BACKUP_CURSOR_UNUSABLE, EVENT_BACKUP_OBJECT_FAILED, LOG_COMPONENT_BACKUP,
    LOG_SUBSYSTEM_GDRIVE,
};
use futures::StreamExt;
use futures::stream;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// How long a node waits for the leader lock before concluding another node leads.
pub const LEADER_LOCK_TIMEOUT: Duration = Duration::from_secs(2);
/// Walked entries between cursor saves when nothing needs uploading.
const CURSOR_SAVE_EVERY: u64 = 1_000;
/// Batches hold this many candidates per worker.
const BATCH_PER_WORKER: usize = 4;
const CURSOR_PREFIX: &[u8] = b"v1\n";

/// Why a pass ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CycleEnd {
    /// Every selected bucket was walked to its end.
    #[default]
    Completed,
    /// Another node holds the backup lock.
    NotLeader,
    /// The upload budget is spent; resume after `retry_after`.
    Paused {
        retry_after: Duration,
    },
    /// The Shared Drive is full; uploads stop until items are freed.
    ItemLimit,
    /// A failure every object would hit (credentials, quota) stopped the pass.
    Aborted {
        class: &'static str,
    },
    /// The leader lock's refresh quorum was lost mid-pass.
    LeaseLost,
    /// An operator paused the backup; the pass stops before its next batch.
    OperatorPaused,
    Cancelled,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CycleReport {
    pub buckets: usize,
    pub scanned: u64,
    pub uploaded: u64,
    pub bytes_uploaded: u64,
    pub tier_linked: u64,
    pub up_to_date: u64,
    pub skipped_ssec: u64,
    pub skipped_delete_marker: u64,
    pub superseded: u64,
    pub failed: u64,
    pub end: CycleEnd,
}

enum Flow {
    Continue,
    Stop(CycleEnd),
}

pub struct Reconciler<S: BackupStorage> {
    storage: Arc<S>,
    worker: Arc<Worker<S>>,
    buckets: BucketSelector,
    workers: usize,
    stats: Arc<BackupStats>,
}

fn encode_cursor(marker: &str) -> Vec<u8> {
    let mut data = CURSOR_PREFIX.to_vec();
    data.extend_from_slice(marker.as_bytes());
    data
}

fn decode_cursor(data: &[u8]) -> Option<String> {
    let marker = data.strip_prefix(CURSOR_PREFIX)?;
    std::str::from_utf8(marker)
        .ok()
        .filter(|marker| !marker.is_empty())
        .map(str::to_string)
}

impl<S: BackupStorage> Reconciler<S> {
    pub fn new(
        storage: Arc<S>,
        worker: Arc<Worker<S>>,
        buckets: BucketSelector,
        workers: usize,
        stats: Arc<BackupStats>,
    ) -> Self {
        Self {
            storage,
            worker,
            buckets,
            workers: workers.max(1),
            stats,
        }
    }

    /// One reconcile pass. `Err` is reserved for failures before any bucket is walked.
    pub async fn run_cycle(&self, cancel: &CancellationToken) -> Result<CycleReport, BackupError> {
        let mut report = CycleReport::default();
        let Some(lease) = self.storage.acquire_leader(LEADER_LOCK_TIMEOUT).await? else {
            report.end = CycleEnd::NotLeader;
            return Ok(report);
        };
        let buckets: Vec<String> = self
            .storage
            .list_buckets()
            .await?
            .into_iter()
            .filter(|bucket| self.buckets.includes(bucket))
            .collect();
        report.buckets = buckets.len();

        for bucket in buckets {
            if cancel.is_cancelled() {
                report.end = CycleEnd::Cancelled;
                break;
            }
            match self.process_bucket(&bucket, lease.as_ref(), cancel, &mut report).await {
                Ok(Flow::Continue) => {}
                Ok(Flow::Stop(end)) => {
                    report.end = end;
                    break;
                }
                Err(err) => {
                    report.failed += 1;
                    self.stats.record_failure(err.class());
                    warn!(
                        event = EVENT_BACKUP_BUCKET_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        class = err.class(),
                        "Backup could not walk a bucket"
                    );
                    if err.is_systemic() {
                        report.end = CycleEnd::Aborted { class: err.class() };
                        break;
                    }
                }
            }
        }
        self.stats.record_cycle();
        self.stats.set_pending_in_pass(0);
        self.stats
            .record_cycle_end(report.end.label(), report.end == CycleEnd::Completed);
        Ok(report)
    }

    async fn process_bucket(
        &self,
        bucket: &str,
        lease: &dyn LeaderLease,
        cancel: &CancellationToken,
        report: &mut CycleReport,
    ) -> Result<Flow, BackupError> {
        let marker = self.read_cursor(bucket).await;
        let walk_cancel = cancel.child_token();
        let mut rx = self.storage.walk_latest(bucket, marker, walk_cancel.clone()).await?;
        let batch_cap = self.workers.saturating_mul(BATCH_PER_WORKER);
        let mut batch: Vec<ObjectVersion> = Vec::with_capacity(batch_cap);
        let mut last_seen: Option<String> = None;
        let mut since_save = 0u64;
        let mut walk_complete = true;

        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    walk_cancel.cancel();
                    return Ok(Flow::Stop(CycleEnd::Cancelled));
                }
                next = rx.recv() => next,
            };
            let Some(entry) = next else { break };
            let version = match entry {
                Ok(version) => version,
                Err(err) => {
                    walk_complete = false;
                    report.failed += 1;
                    self.stats.record_failure("walk");
                    warn!(
                        event = EVENT_BACKUP_OBJECT_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        error = %err,
                        "Backup walk could not list an object"
                    );
                    continue;
                }
            };
            report.scanned += 1;
            since_save += 1;
            last_seen = Some(version.key.clone());
            match classify(&version) {
                Action::SkipDeleteMarker => {
                    self.apply(Outcome::SkippedDeleteMarker, report);
                }
                Action::SkipSsec => {
                    self.apply(Outcome::SkippedSsec, report);
                }
                Action::UpToDate => {
                    self.apply(Outcome::UpToDate, report);
                }
                Action::LinkTier | Action::Upload => {
                    batch.push(version);
                    self.stats.set_pending_in_pass(batch.len());
                }
            }
            if batch.len() >= batch_cap || since_save >= CURSOR_SAVE_EVERY {
                since_save = 0;
                if let Some(end) = self.flush(bucket, &mut batch, last_seen.as_deref(), lease, report).await? {
                    walk_cancel.cancel();
                    return Ok(Flow::Stop(end));
                }
            }
        }
        if let Some(end) = self.flush(bucket, &mut batch, last_seen.as_deref(), lease, report).await? {
            return Ok(Flow::Stop(end));
        }
        if walk_complete && let Err(err) = self.storage.clear_cursor(bucket).await {
            debug!(
                event = EVENT_BACKUP_CURSOR_UNUSABLE,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                bucket = %bucket,
                error = %err,
                "Backup could not clear a finished bucket cursor"
            );
        }
        Ok(Flow::Continue)
    }

    /// Process the batch, then persist the cursor when the whole batch finished. Returns why the pass
    /// must stop, if it must.
    async fn flush(
        &self,
        bucket: &str,
        batch: &mut Vec<ObjectVersion>,
        last_seen: Option<&str>,
        lease: &dyn LeaderLease,
        report: &mut CycleReport,
    ) -> Result<Option<CycleEnd>, BackupError> {
        if lease.is_lost() {
            return Ok(Some(CycleEnd::LeaseLost));
        }
        // The batch is dropped unprocessed and the cursor stays put, so a resumed pass redoes it.
        if !batch.is_empty() && self.stats.is_paused() {
            batch.clear();
            self.stats.set_pending_in_pass(0);
            return Ok(Some(CycleEnd::OperatorPaused));
        }
        let items = std::mem::take(batch);
        self.stats.set_pending_in_pass(0);
        let worker = &self.worker;
        let results: Vec<(String, Result<Outcome, BackupError>)> = stream::iter(items)
            .map(|version| async move {
                let result = worker.process(&version).await;
                (version.key, result)
            })
            .buffer_unordered(self.workers)
            .collect()
            .await;

        let mut stop = None;
        let mut hold_cursor = false;
        for (key, result) in results {
            match result {
                Ok(outcome) => {
                    if let Some(end) = self.apply(outcome, report) {
                        hold_cursor = true;
                        stop.get_or_insert(end);
                    }
                }
                Err(err) => {
                    report.failed += 1;
                    self.stats.record_failure(err.class());
                    warn!(
                        event = EVENT_BACKUP_OBJECT_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        object = %key,
                        class = err.class(),
                        "Backup of an object failed; the next pass retries it"
                    );
                    if err.is_systemic() {
                        hold_cursor = true;
                        stop.get_or_insert(CycleEnd::Aborted { class: err.class() });
                    }
                }
            }
        }
        // The lease can be lost while the batch runs; a node that lost it must not advance shared state.
        if lease.is_lost() {
            return Ok(Some(CycleEnd::LeaseLost));
        }
        if !hold_cursor && let Some(marker) = last_seen {
            self.save_cursor(bucket, marker).await;
        }
        Ok(stop)
    }

    /// Count an outcome; returns the pass-ending condition it implies, if any.
    fn apply(&self, outcome: Outcome, report: &mut CycleReport) -> Option<CycleEnd> {
        self.stats.record_outcome(&outcome);
        match outcome {
            Outcome::Uploaded { bytes } => {
                report.uploaded += 1;
                report.bytes_uploaded = report.bytes_uploaded.saturating_add(bytes);
            }
            Outcome::TierLinked => report.tier_linked += 1,
            Outcome::UpToDate => report.up_to_date += 1,
            Outcome::SkippedDeleteMarker => report.skipped_delete_marker += 1,
            Outcome::SkippedSsec => report.skipped_ssec += 1,
            Outcome::Superseded => report.superseded += 1,
            Outcome::Paused { retry_after } => return Some(CycleEnd::Paused { retry_after }),
            Outcome::ItemLimit => return Some(CycleEnd::ItemLimit),
        }
        None
    }

    async fn read_cursor(&self, bucket: &str) -> Option<String> {
        match self.storage.load_cursor(bucket).await {
            Ok(None) => None,
            Ok(Some(data)) => {
                let marker = decode_cursor(&data);
                if marker.is_none() {
                    debug!(
                        event = EVENT_BACKUP_CURSOR_UNUSABLE,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        bucket = %bucket,
                        "Backup ignored an undecodable cursor and starts the bucket over"
                    );
                }
                marker
            }
            Err(err) => {
                debug!(
                    event = EVENT_BACKUP_CURSOR_UNUSABLE,
                    component = LOG_COMPONENT_BACKUP,
                    subsystem = LOG_SUBSYSTEM_GDRIVE,
                    bucket = %bucket,
                    error = %err,
                    "Backup could not read its cursor and starts the bucket over"
                );
                None
            }
        }
    }

    async fn save_cursor(&self, bucket: &str, marker: &str) {
        if let Err(err) = self.storage.save_cursor(bucket, encode_cursor(marker)).await {
            debug!(
                event = EVENT_BACKUP_CURSOR_UNUSABLE,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                bucket = %bucket,
                error = %err,
                "Backup could not persist its cursor; a restart repeats this part of the walk"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_and_rejects_foreign_data() {
        assert_eq!(decode_cursor(&encode_cursor("photos/a b.jpg")).as_deref(), Some("photos/a b.jpg"));
        assert_eq!(decode_cursor(b"v2\nx"), None);
        assert_eq!(decode_cursor(b"v1\n"), None, "an empty marker restarts the walk");
        assert_eq!(decode_cursor(b"v1\n\xff\xfe"), None, "non-UTF-8 is unusable");
        assert_eq!(decode_cursor(b""), None);
    }
}
