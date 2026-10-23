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

//! Counters of the running backup service.

use crate::worker::Outcome;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Seconds since the Unix epoch; `0` if the clock is before it.
pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[derive(Default)]
pub struct BackupStats {
    uploaded: AtomicU64,
    bytes_uploaded: AtomicU64,
    tier_linked: AtomicU64,
    up_to_date: AtomicU64,
    skipped_ssec: AtomicU64,
    skipped_delete_marker: AtomicU64,
    superseded: AtomicU64,
    failed: AtomicU64,
    cycles: AtomicU64,
    hints_queued: AtomicU64,
    hints_dropped: AtomicU64,
    hints_handled: AtomicU64,
    marked_deleted: AtomicU64,
    trashed_deleted: AtomicU64,
    gc_sweeps: AtomicU64,
    /// The Shared Drive item cap was hit: uploads are stopped until an operator frees items.
    item_limit_reached: AtomicBool,
    /// Operator pause, shared with every worker that must honor it.
    paused: AtomicBool,
    failures_by_class: Mutex<BTreeMap<&'static str, u64>>,
    /// Versions the running pass has queued but not finished.
    pending_in_pass: AtomicU64,
    /// Unix seconds of the last pass that walked buckets as leader; `0` before the first.
    last_cycle_unix: AtomicU64,
    /// Unix seconds of the last pass that walked every selected bucket to its end; `0` before the first.
    last_completed_unix: AtomicU64,
    last_cycle_result: Mutex<Option<&'static str>>,
}

/// Point-in-time copy of [`BackupStats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatsSnapshot {
    pub uploaded: u64,
    pub bytes_uploaded: u64,
    pub tier_linked: u64,
    pub up_to_date: u64,
    pub skipped_ssec: u64,
    pub skipped_delete_marker: u64,
    pub superseded: u64,
    pub failed: u64,
    pub cycles: u64,
    /// Change hints accepted into the fast-path queue.
    pub hints_queued: u64,
    /// Change hints discarded because the queue was full; the reconcile pass covers them.
    pub hints_dropped: u64,
    pub hints_handled: u64,
    /// Drive copies marked as deleted (retention clock started).
    pub marked_deleted: u64,
    /// Drive copies trashed once their retention elapsed.
    pub trashed_deleted: u64,
    pub gc_sweeps: u64,
    pub item_limit_reached: bool,
}

impl BackupStats {
    pub fn record_upload(&self, bytes: u64) {
        self.uploaded.fetch_add(1, Ordering::Relaxed);
        self.bytes_uploaded.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn record_tier_link(&self) {
        self.tier_linked.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_up_to_date(&self) {
        self.up_to_date.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_skipped_ssec(&self) {
        self.skipped_ssec.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_skipped_delete_marker(&self) {
        self.skipped_delete_marker.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_superseded(&self) {
        self.superseded.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a failure under its stable `class` label (see `BackupError::class`).
    pub fn record_failure(&self, class: &'static str) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        *self
            .failures_by_class
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(class)
            .or_insert(0) += 1;
    }

    pub fn failures_by_class(&self) -> BTreeMap<&'static str, u64> {
        self.failures_by_class
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    pub fn set_pending_in_pass(&self, pending: usize) {
        self.pending_in_pass
            .store(u64::try_from(pending).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Versions waiting to be backed up on this node: queued in the running pass, plus hints not yet handled.
    pub fn pending(&self) -> u64 {
        let hints = self
            .hints_queued
            .load(Ordering::Relaxed)
            .saturating_sub(self.hints_handled.load(Ordering::Relaxed));
        self.pending_in_pass.load(Ordering::Relaxed).saturating_add(hints)
    }

    /// Note how a pass that walked buckets as leader ended. `completed` is true only when every selected bucket was walked.
    pub fn record_cycle_end(&self, result: &'static str, completed: bool) {
        let now = now_unix();
        self.last_cycle_unix.store(now, Ordering::Relaxed);
        if completed {
            self.last_completed_unix.store(now, Ordering::Relaxed);
        }
        *self
            .last_cycle_result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
    }

    /// `(finished_unix, result)` of the last pass this node led.
    pub fn last_cycle(&self) -> Option<(u64, &'static str)> {
        let result = (*self
            .last_cycle_result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))?;
        Some((self.last_cycle_unix.load(Ordering::Relaxed), result))
    }

    /// Unix seconds of the last fully completed pass on this node.
    pub fn last_completed_unix(&self) -> Option<u64> {
        Some(self.last_completed_unix.load(Ordering::Relaxed)).filter(|at| *at != 0)
    }

    pub fn record_cycle(&self) {
        self.cycles.fetch_add(1, Ordering::Relaxed);
    }

    /// Count what happened to one version. A paused outcome uploaded nothing and is not counted.
    pub fn record_outcome(&self, outcome: &Outcome) {
        match outcome {
            Outcome::Uploaded { bytes } => self.record_upload(*bytes),
            Outcome::TierLinked => self.record_tier_link(),
            Outcome::UpToDate => self.record_up_to_date(),
            Outcome::SkippedDeleteMarker => self.record_skipped_delete_marker(),
            Outcome::SkippedSsec => self.record_skipped_ssec(),
            Outcome::Superseded => self.record_superseded(),
            Outcome::ItemLimit => self.set_item_limit_reached(true),
            Outcome::Paused { .. } => {}
        }
    }

    pub fn record_hint_queued(&self) {
        self.hints_queued.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_hint_dropped(&self) {
        self.hints_dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_hint_handled(&self) {
        self.hints_handled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_marked_deleted(&self, files: u64) {
        self.marked_deleted.fetch_add(files, Ordering::Relaxed);
    }

    pub fn record_trashed_deleted(&self) {
        self.trashed_deleted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_gc_sweep(&self) {
        self.gc_sweeps.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_item_limit_reached(&self, reached: bool) {
        self.item_limit_reached.store(reached, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            uploaded: self.uploaded.load(Ordering::Relaxed),
            bytes_uploaded: self.bytes_uploaded.load(Ordering::Relaxed),
            tier_linked: self.tier_linked.load(Ordering::Relaxed),
            up_to_date: self.up_to_date.load(Ordering::Relaxed),
            skipped_ssec: self.skipped_ssec.load(Ordering::Relaxed),
            skipped_delete_marker: self.skipped_delete_marker.load(Ordering::Relaxed),
            superseded: self.superseded.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            cycles: self.cycles.load(Ordering::Relaxed),
            hints_queued: self.hints_queued.load(Ordering::Relaxed),
            hints_dropped: self.hints_dropped.load(Ordering::Relaxed),
            hints_handled: self.hints_handled.load(Ordering::Relaxed),
            marked_deleted: self.marked_deleted.load(Ordering::Relaxed),
            trashed_deleted: self.trashed_deleted.load(Ordering::Relaxed),
            gc_sweeps: self.gc_sweeps.load(Ordering::Relaxed),
            item_limit_reached: self.item_limit_reached.load(Ordering::Relaxed),
        }
    }
}
