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

//! Google Drive backup metrics collector.
//!
//! The application registers a snapshot function; while backup is not running it returns `None`
//! and nothing is exported.

use crate::metrics::report::PrometheusMetric;
use crate::metrics::schema::backup_gdrive::{
    BACKUP_GDRIVE_BUDGET_REMAINING_BYTES_MD, BACKUP_GDRIVE_FAILURES_TOTAL_MD, BACKUP_GDRIVE_LAG_SECONDS_MD,
    BACKUP_GDRIVE_LAST_RECONCILE_TIMESTAMP_MD, BACKUP_GDRIVE_PENDING_MD, BACKUP_GDRIVE_SKIPPED_TOTAL_MD,
    BACKUP_GDRIVE_UPLOADED_BYTES_TOTAL_MD, BACKUP_GDRIVE_UPLOADED_OBJECTS_TOTAL_MD, CLASS_L, REASON_L,
};
use std::collections::BTreeMap;
use std::sync::OnceLock;

/// Obs-side projection of the backup service's status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupGdriveStats {
    pub pending: u64,
    pub uploaded_bytes: u64,
    pub uploaded_objects: u64,
    /// Failure class -> count.
    pub failures: BTreeMap<String, u64>,
    /// Skip reason -> count.
    pub skipped: BTreeMap<String, u64>,
    pub lag_seconds: Option<u64>,
    pub budget_remaining_bytes: u64,
    pub last_reconcile_unix: Option<u64>,
}

static BACKUP_GDRIVE_METRICS_SOURCE: OnceLock<fn() -> Option<BackupGdriveStats>> = OnceLock::new();

/// Register the application-owned snapshot before starting the collector. Only the first call takes effect.
pub fn register_backup_gdrive_metrics_source(snapshot: fn() -> Option<BackupGdriveStats>) -> bool {
    BACKUP_GDRIVE_METRICS_SOURCE.set(snapshot).is_ok()
}

pub fn collect_backup_gdrive_stats() -> Option<BackupGdriveStats> {
    BACKUP_GDRIVE_METRICS_SOURCE.get().and_then(|snapshot| snapshot())
}

pub fn collect_backup_gdrive_metrics(stats: Option<&BackupGdriveStats>) -> Vec<PrometheusMetric> {
    let Some(stats) = stats else {
        return Vec::new();
    };
    let mut metrics = vec![
        PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_PENDING_MD, stats.pending as f64),
        PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_UPLOADED_BYTES_TOTAL_MD, stats.uploaded_bytes as f64),
        PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_UPLOADED_OBJECTS_TOTAL_MD, stats.uploaded_objects as f64),
        PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_BUDGET_REMAINING_BYTES_MD, stats.budget_remaining_bytes as f64),
    ];
    for (class, count) in &stats.failures {
        metrics.push(
            PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_FAILURES_TOTAL_MD, *count as f64)
                .with_label_owned(CLASS_L, class.clone()),
        );
    }
    for (reason, count) in &stats.skipped {
        metrics.push(
            PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_SKIPPED_TOTAL_MD, *count as f64)
                .with_label_owned(REASON_L, reason.clone()),
        );
    }
    if let Some(lag) = stats.lag_seconds {
        metrics.push(PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_LAG_SECONDS_MD, lag as f64));
    }
    if let Some(at) = stats.last_reconcile_unix {
        metrics.push(PrometheusMetric::from_descriptor(&BACKUP_GDRIVE_LAST_RECONCILE_TIMESTAMP_MD, at as f64));
    }
    metrics
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(metrics: &[PrometheusMetric]) -> Vec<String> {
        metrics.iter().map(|metric| metric.name.to_string()).collect()
    }

    #[test]
    fn nothing_is_exported_while_backup_is_not_running() {
        assert!(collect_backup_gdrive_metrics(None).is_empty());
    }

    #[test]
    fn a_running_backup_exports_every_series_with_its_labels() {
        let stats = BackupGdriveStats {
            pending: 3,
            uploaded_bytes: 4096,
            uploaded_objects: 2,
            failures: BTreeMap::from([("auth".to_string(), 1), ("store".to_string(), 5)]),
            skipped: BTreeMap::from([("ssec".to_string(), 7)]),
            lag_seconds: Some(60),
            budget_remaining_bytes: 1000,
            last_reconcile_unix: Some(1_700_000_000),
        };

        let metrics = collect_backup_gdrive_metrics(Some(&stats));

        let mut names = names(&metrics);
        names.sort();
        assert_eq!(
            names,
            [
                "rustfs_backup_gdrive_budget_remaining_bytes",
                "rustfs_backup_gdrive_failures_total",
                "rustfs_backup_gdrive_failures_total",
                "rustfs_backup_gdrive_lag_seconds",
                "rustfs_backup_gdrive_last_reconcile_timestamp",
                "rustfs_backup_gdrive_pending",
                "rustfs_backup_gdrive_skipped_total",
                "rustfs_backup_gdrive_uploaded_bytes_total",
                "rustfs_backup_gdrive_uploaded_objects_total",
            ]
        );
        let store_failures = metrics
            .iter()
            .find(|metric| metric.name == "rustfs_backup_gdrive_failures_total" && metric.value == 5.0)
            .expect("the store failure series");
        assert!(
            store_failures
                .labels
                .iter()
                .any(|(key, value)| *key == CLASS_L && value.as_ref() == "store")
        );
    }

    #[test]
    fn lag_and_last_reconcile_are_absent_until_a_pass_completes() {
        let metrics = collect_backup_gdrive_metrics(Some(&BackupGdriveStats::default()));
        let names = names(&metrics);
        assert!(
            !names
                .iter()
                .any(|name| name.ends_with("lag_seconds") || name.ends_with("last_reconcile_timestamp"))
        );
        assert_eq!(names.len(), 4);
    }
}
