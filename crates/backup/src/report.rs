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

//! The operator-facing view of a running backup service: the admin status response and the metrics
//! source. It carries counts, timestamps and labels only, never credentials, object keys or file IDs.

use crate::budget::DailyBudget;
use crate::stats::{BackupStats, now_unix};
use serde::Serialize;
use std::collections::BTreeMap;

/// Outcome of the last pass this node led.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastReconcile {
    pub finished_unix: u64,
    pub result: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BudgetReport {
    pub limit_bytes: u64,
    pub remaining_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HintsReport {
    pub queued: u64,
    pub dropped: u64,
    pub handled: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeleteGcReport {
    pub sweeps: u64,
    pub marked: u64,
    pub trashed: u64,
}

/// Counters are node-local and start at zero when the process starts: only the leader's figures
/// describe the backup as a whole, and the pause flag is the one cluster-wide field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServiceReport {
    pub paused: bool,
    pub item_limit_reached: bool,
    pub pending: u64,
    pub uploaded_objects: u64,
    pub uploaded_bytes: u64,
    pub tier_linked: u64,
    pub up_to_date: u64,
    pub cycles: u64,
    /// Failures by stable class label.
    pub failures: BTreeMap<String, u64>,
    /// Versions deliberately not backed up, by reason.
    pub skipped: BTreeMap<String, u64>,
    pub last_reconcile: Option<LastReconcile>,
    /// Unix seconds of the last pass that walked every selected bucket.
    pub last_completed_reconcile_unix: Option<u64>,
    /// Seconds since `last_completed_reconcile_unix`.
    pub lag_seconds: Option<u64>,
    pub budget: BudgetReport,
    pub hints: HintsReport,
    pub delete_gc: DeleteGcReport,
}

impl ServiceReport {
    pub(crate) fn collect(stats: &BackupStats, budget: &DailyBudget) -> Self {
        Self::collect_at(stats, budget, now_unix())
    }

    pub(crate) fn collect_at(stats: &BackupStats, budget: &DailyBudget, now: u64) -> Self {
        let snapshot = stats.snapshot();
        let last_completed = stats.last_completed_unix();
        Self {
            paused: stats.is_paused(),
            item_limit_reached: snapshot.item_limit_reached,
            pending: stats.pending(),
            uploaded_objects: snapshot.uploaded,
            uploaded_bytes: snapshot.bytes_uploaded,
            tier_linked: snapshot.tier_linked,
            up_to_date: snapshot.up_to_date,
            cycles: snapshot.cycles,
            failures: stats
                .failures_by_class()
                .into_iter()
                .map(|(class, count)| (class.to_string(), count))
                .collect(),
            skipped: BTreeMap::from([
                ("ssec".to_string(), snapshot.skipped_ssec),
                ("delete_marker".to_string(), snapshot.skipped_delete_marker),
                ("superseded".to_string(), snapshot.superseded),
            ]),
            last_reconcile: stats.last_cycle().map(|(finished_unix, result)| LastReconcile {
                finished_unix,
                result: result.to_string(),
            }),
            last_completed_reconcile_unix: last_completed,
            lag_seconds: last_completed.map(|at| now.saturating_sub(at)),
            budget: BudgetReport {
                limit_bytes: budget.limit(),
                remaining_bytes: budget.remaining(),
            },
            hints: HintsReport {
                queued: snapshot.hints_queued,
                dropped: snapshot.hints_dropped,
                handled: snapshot.hints_handled,
            },
            delete_gc: DeleteGcReport {
                sweeps: snapshot.gc_sweeps,
                marked: snapshot.marked_deleted,
                trashed: snapshot.trashed_deleted,
            },
        }
    }
}
