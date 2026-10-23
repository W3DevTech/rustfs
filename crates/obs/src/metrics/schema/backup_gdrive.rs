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

//! Google Drive backup metric descriptors.
//!
//! Counters follow the running node and restart from zero with the process; the series set is
//! bounded by the backup's fixed failure classes and skip reasons, never by bucket or object names.

use crate::{MetricDescriptor, MetricName, new_counter_md, new_gauge_md, subsystems};
use std::sync::LazyLock;

/// Failure class (see `BackupError::class` in the backup crate).
pub const CLASS_L: &str = "class";
/// Why a version was deliberately not backed up.
pub const REASON_L: &str = "reason";

const PENDING: &str = "pending";
const UPLOADED_BYTES_TOTAL: &str = "uploaded_bytes_total";
const UPLOADED_OBJECTS_TOTAL: &str = "uploaded_objects_total";
const FAILURES_TOTAL: &str = "failures_total";
const LAG_SECONDS: &str = "lag_seconds";
const BUDGET_REMAINING_BYTES: &str = "budget_remaining_bytes";
const LAST_RECONCILE_TIMESTAMP: &str = "last_reconcile_timestamp";
const SKIPPED_TOTAL: &str = "skipped_total";

pub static BACKUP_GDRIVE_PENDING_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::from(PENDING),
        "Object versions waiting to be backed up to Google Drive on this node",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_UPLOADED_BYTES_TOTAL_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::from(UPLOADED_BYTES_TOTAL),
        "Total bytes this node uploaded to Google Drive for backup",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_UPLOADED_OBJECTS_TOTAL_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::from(UPLOADED_OBJECTS_TOTAL),
        "Total object versions this node uploaded to Google Drive for backup",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_FAILURES_TOTAL_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::from(FAILURES_TOTAL),
        "Total Google Drive backup failures on this node by failure class",
        &[CLASS_L],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_LAG_SECONDS_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::from(LAG_SECONDS),
        "Seconds since the last Google Drive backup pass walked every selected bucket; absent until a pass completes",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_BUDGET_REMAINING_BYTES_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::from(BUDGET_REMAINING_BYTES),
        "Bytes this node may still upload to Google Drive in the current 24 hour window",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_LAST_RECONCILE_TIMESTAMP_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_gauge_md(
        MetricName::from(LAST_RECONCILE_TIMESTAMP),
        "Unix time of the last Google Drive backup pass that walked every selected bucket; absent until a pass completes",
        &[],
        subsystems::BACKUP_GDRIVE,
    )
});

pub static BACKUP_GDRIVE_SKIPPED_TOTAL_MD: LazyLock<MetricDescriptor> = LazyLock::new(|| {
    new_counter_md(
        MetricName::from(SKIPPED_TOTAL),
        "Total object versions Google Drive backup deliberately skipped on this node by reason",
        &[REASON_L],
        subsystems::BACKUP_GDRIVE,
    )
});
