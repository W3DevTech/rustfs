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

//! Admin and metrics view of the Google Drive backup service.
//!
//! The admin routes exist in every build; without the `gdrive` feature, or while backup is not
//! configured, the service is simply not running and the calls here say so.

use http::StatusCode;
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackupControl {
    Pause,
    Resume,
    /// Run a pass now.
    Reconcile,
}

/// A refused control request, described for the admin API: a stable error code, its HTTP status and
/// a message that never carries credentials or object names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ControlError {
    pub code: &'static str,
    pub status: StatusCode,
    pub message: String,
}

impl ControlError {
    /// Backup is not built in, not enabled, or not configured on this node.
    fn not_running() -> Self {
        Self {
            code: "BackupNotRunning",
            status: StatusCode::BAD_REQUEST,
            message: "Google Drive backup is not running on this node".to_string(),
        }
    }

    /// A reconcile request while the backup is paused.
    #[cfg(feature = "gdrive")]
    fn paused() -> Self {
        Self {
            code: "BackupPaused",
            status: StatusCode::CONFLICT,
            message: "Google Drive backup is paused; resume it before requesting a pass".to_string(),
        }
    }

    /// The pause flag could not be persisted; the failure class is safe to return to the caller.
    #[cfg(feature = "gdrive")]
    fn failed(class: &str) -> Self {
        Self {
            code: "BackupControlFailed",
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("could not persist the backup control state ({class})"),
        }
    }
}

#[cfg(feature = "gdrive")]
impl ControlError {
    /// The bucket of an objects listing does not exist.
    fn no_such_bucket() -> Self {
        Self {
            code: "NoSuchBucket",
            status: StatusCode::NOT_FOUND,
            message: "The specified bucket does not exist".to_string(),
        }
    }

    /// The objects listing failed; the store's message is not forwarded.
    fn listing_failed() -> Self {
        Self {
            code: "InternalError",
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "could not list the objects of the bucket".to_string(),
        }
    }

    /// The request body is not a valid restore request.
    fn invalid_restore(message: String) -> Self {
        Self {
            code: "InvalidRestoreRequest",
            status: StatusCode::BAD_REQUEST,
            message,
        }
    }

    /// There is no restore to stop.
    fn restore_idle() -> Self {
        Self {
            code: "RestoreNotRunning",
            status: StatusCode::CONFLICT,
            message: "no restore is running".to_string(),
        }
    }

    /// A restore that could not start. Every message is fixed text or a failure class, never object
    /// names or credentials.
    fn restore_refused(err: &rustfs_backup::RestoreError) -> Self {
        use rustfs_backup::RestoreError;
        let (code, status, message) = match err {
            RestoreError::InvalidRequest(reason) => ("InvalidRestoreRequest", StatusCode::BAD_REQUEST, reason.clone()),
            RestoreError::AlreadyRunning => (
                "RestoreRunning",
                StatusCode::CONFLICT,
                "a restore is already running on this node".to_string(),
            ),
            RestoreError::NotLeader => (
                "RestoreBusy",
                StatusCode::CONFLICT,
                "another node holds the backup lock: a backup pass or restore is running; pause the backup and retry".to_string(),
            ),
            RestoreError::TargetBucketMissing => (
                "RestoreTargetNotFound",
                StatusCode::NOT_FOUND,
                "the target bucket does not exist; create it first".to_string(),
            ),
            RestoreError::Backup(_) => (
                "RestoreFailed",
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not start the restore ({})", err.class()),
            ),
        };
        Self { code, status, message }
    }
}

/// Status document: `{"enabled": false}` while backup is not running, else the service report.
pub(crate) fn status() -> Value {
    imp::status()
}

pub(crate) async fn control(action: BackupControl) -> Result<(), ControlError> {
    imp::control(action).await
}

/// Start a restore from the JSON request `body`; answers with the initial status document.
pub(crate) async fn restore_start(body: &[u8]) -> Result<Value, ControlError> {
    imp::restore_start(body).await
}

/// Ask the running restore to stop; answers with the status document as it stands.
pub(crate) async fn restore_cancel() -> Result<Value, ControlError> {
    imp::restore_cancel().await
}

/// Progress of the latest restore.
pub(crate) async fn restore_status() -> Result<Value, ControlError> {
    imp::restore_status().await
}

/// A validated `GET /v3/backup/objects` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjectsQuery {
    pub bucket: String,
    pub prefix: String,
    pub marker: Option<String>,
    pub max_keys: u16,
}

/// The configuration this node's backup runs with, as a JSON document without the `tiers` list and without
/// any secret.
pub(crate) async fn config_document() -> Value {
    imp::config_document().await
}

/// One page of per-object storage locations for the latest version of each key.
pub(crate) async fn objects_document(query: &ObjectsQuery) -> Result<Value, ControlError> {
    imp::objects_document(query).await
}

#[cfg(feature = "gdrive")]
pub(crate) fn register_metrics() {
    use rustfs_obs::metrics::{BackupGdriveStats, register_backup_gdrive_metrics_source};

    fn snapshot() -> Option<BackupGdriveStats> {
        let report = rustfs_backup::installed_service()?.report();
        Some(BackupGdriveStats {
            pending: report.pending,
            uploaded_bytes: report.uploaded_bytes,
            uploaded_objects: report.uploaded_objects,
            failures: report.failures,
            skipped: report.skipped,
            lag_seconds: report.lag_seconds,
            budget_remaining_bytes: report.budget.remaining_bytes,
            last_reconcile_unix: report.last_completed_reconcile_unix,
        })
    }
    register_backup_gdrive_metrics_source(snapshot);
}

#[cfg(feature = "gdrive")]
mod imp {
    use super::{BackupControl, ControlError, ObjectsQuery};
    use serde_json::{Value, json};

    pub(super) fn status() -> Value {
        match rustfs_backup::installed_service() {
            Some(service) => match serde_json::to_value(service.report()) {
                Ok(Value::Object(mut report)) => {
                    report.insert("enabled".to_string(), Value::Bool(true));
                    Value::Object(report)
                }
                _ => json!({ "enabled": true }),
            },
            None => json!({ "enabled": false }),
        }
    }

    pub(super) async fn control(action: BackupControl) -> Result<(), ControlError> {
        let service = rustfs_backup::installed_service().ok_or_else(ControlError::not_running)?;
        match action {
            BackupControl::Pause | BackupControl::Resume => service
                .set_paused(action == BackupControl::Pause)
                .await
                .map_err(|err| ControlError::failed(err.class())),
            BackupControl::Reconcile if service.request_reconcile() => Ok(()),
            BackupControl::Reconcile => Err(ControlError::paused()),
        }
    }

    pub(super) async fn restore_start(body: &[u8]) -> Result<Value, ControlError> {
        let service = rustfs_backup::installed_service().ok_or_else(ControlError::not_running)?;
        let request: rustfs_backup::RestoreRequest = serde_json::from_slice(body)
            .map_err(|err| ControlError::invalid_restore(format!("the request body is not a valid restore request: {err}")))?;
        let status = service
            .start_restore(&request)
            .await
            .map_err(|err| ControlError::restore_refused(&err))?;
        Ok(serde_json::to_value(status).unwrap_or_else(|_| json!({ "state": "running" })))
    }

    pub(super) async fn restore_cancel() -> Result<Value, ControlError> {
        let service = rustfs_backup::installed_service().ok_or_else(ControlError::not_running)?;
        match service.cancel_restore().await {
            Ok(rustfs_backup::RestoreCancel::Requested) => {}
            Ok(rustfs_backup::RestoreCancel::NotRunning) => return Err(ControlError::restore_idle()),
            Err(err) => return Err(ControlError::failed(err.class())),
        }
        Ok(serde_json::to_value(service.restore_status().await).unwrap_or_else(|_| json!({ "state": "unknown" })))
    }

    pub(super) async fn restore_status() -> Result<Value, ControlError> {
        let service = rustfs_backup::installed_service().ok_or_else(ControlError::not_running)?;
        Ok(serde_json::to_value(service.restore_status().await).unwrap_or_else(|_| json!({ "state": "unknown" })))
    }

    pub(super) async fn config_document() -> Value {
        let deployment_id = rustfs_backup::EcStoreBackend::deployment_id().unwrap_or_default();
        let stored = rustfs_config::server_config::get_global_server_config()
            .and_then(|config| config.get_value(rustfs_config::BACKUP_GDRIVE_SUB_SYS, rustfs_config::DEFAULT_DELIMITER));
        let view = rustfs_backup::effective_config_view(&deployment_id, stored.as_ref()).await;
        serde_json::to_value(view).unwrap_or_else(|_| json!({ "enabled": false, "running": false }))
    }

    pub(super) async fn objects_document(query: &ObjectsQuery) -> Result<Value, ControlError> {
        use rustfs_backup::InventoryError;
        let store = crate::runtime_sources::current_object_store_handle().ok_or_else(ControlError::listing_failed)?;
        let page = rustfs_backup::EcStoreBackend::new(store)
            .inventory_page(&query.bucket, &query.prefix, query.marker.as_deref(), query.max_keys)
            .await
            .map_err(|err| match err {
                InventoryError::NoSuchBucket => ControlError::no_such_bucket(),
                InventoryError::Failed => ControlError::listing_failed(),
            })?;
        serde_json::to_value(page.document(&query.bucket, &query.prefix)).map_err(|_| ControlError::listing_failed())
    }
}

#[cfg(not(feature = "gdrive"))]
mod imp {
    use super::{BackupControl, ControlError};
    use serde_json::{Value, json};

    pub(super) fn status() -> Value {
        json!({ "enabled": false })
    }

    pub(super) async fn control(_action: BackupControl) -> Result<(), ControlError> {
        Err(ControlError::not_running())
    }

    pub(super) async fn restore_start(_body: &[u8]) -> Result<Value, ControlError> {
        Err(ControlError::not_running())
    }

    pub(super) async fn restore_cancel() -> Result<Value, ControlError> {
        Err(ControlError::not_running())
    }

    pub(super) async fn restore_status() -> Result<Value, ControlError> {
        Err(ControlError::not_running())
    }

    /// The configuration of a build without Drive backup: nothing enabled, the documented defaults elsewhere.
    pub(super) async fn config_document() -> Value {
        use rustfs_config::{
            DEFAULT_BACKUP_GDRIVE_BUCKETS, DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS, DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
            DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, DEFAULT_BACKUP_GDRIVE_QPS,
            DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS, DEFAULT_BACKUP_GDRIVE_WORKERS,
        };
        json!({
            "enabled": false,
            "running": false,
            "credentials_configured": false,
            "service_account_email": "",
            "project_id": "",
            "shared_drive_id": "",
            "root_folder_id": "",
            "deployment_folder": "",
            "drive_url": "",
            "buckets": [DEFAULT_BACKUP_GDRIVE_BUCKETS],
            "reconcile_interval_secs": DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
            "gc_interval_secs": DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
            "delete_retention_days": DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
            "max_daily_upload_bytes": DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
            "workers": DEFAULT_BACKUP_GDRIVE_WORKERS,
            "qps": DEFAULT_BACKUP_GDRIVE_QPS,
            "settings_source": "default",
            "restart_required_to_change": true,
        })
    }

    pub(super) async fn objects_document(_query: &ObjectsQuery) -> Result<Value, ControlError> {
        Err(ControlError::not_running())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn controls_report_not_running_and_status_reports_disabled_without_a_service() {
        // No test in this binary installs the process-wide service.
        assert_eq!(status(), json!({ "enabled": false }));
        for action in [BackupControl::Pause, BackupControl::Resume, BackupControl::Reconcile] {
            assert_eq!(control(action).await, Err(ControlError::not_running()));
        }
        assert_eq!(restore_start(br#"{"bucket":"photos"}"#).await, Err(ControlError::not_running()));
        assert_eq!(restore_status().await, Err(ControlError::not_running()));
        assert_eq!(restore_cancel().await, Err(ControlError::not_running()));
    }

    #[tokio::test]
    async fn config_document_without_a_service_reports_backup_off_and_never_a_secret() {
        let doc = config_document().await;
        assert_eq!(doc["enabled"], json!(false));
        assert_eq!(doc["running"], json!(false));
        assert_eq!(doc["credentials_configured"], json!(false));
        assert_eq!(doc["restart_required_to_change"], json!(true));
        assert_eq!(doc["buckets"], json!(["*"]));
        let text = doc.to_string();
        assert!(!text.contains("private_key") && !text.contains("credentials_secret"), "{text}");
    }

    #[test]
    fn refusals_carry_stable_codes_and_statuses() {
        let not_running = ControlError::not_running();
        assert_eq!((not_running.code, not_running.status), ("BackupNotRunning", StatusCode::BAD_REQUEST));
    }

    #[cfg(feature = "gdrive")]
    #[test]
    fn gdrive_refusals_carry_stable_codes_statuses_and_no_detail_beyond_the_class() {
        let paused = ControlError::paused();
        assert_eq!((paused.code, paused.status), ("BackupPaused", StatusCode::CONFLICT));

        use rustfs_backup::RestoreError;
        for (err, code, status) in [
            (
                RestoreError::InvalidRequest("bad".to_string()),
                "InvalidRestoreRequest",
                StatusCode::BAD_REQUEST,
            ),
            (RestoreError::AlreadyRunning, "RestoreRunning", StatusCode::CONFLICT),
            (RestoreError::NotLeader, "RestoreBusy", StatusCode::CONFLICT),
            (RestoreError::TargetBucketMissing, "RestoreTargetNotFound", StatusCode::NOT_FOUND),
        ] {
            let refused = ControlError::restore_refused(&err);
            assert_eq!((refused.code, refused.status), (code, status), "{err}");
        }
        let idle = ControlError::restore_idle();
        assert_eq!((idle.code, idle.status), ("RestoreNotRunning", StatusCode::CONFLICT));
        let start_failed = ControlError::restore_refused(&RestoreError::Backup(rustfs_backup::BackupError::SizeUnknown));
        assert_eq!(
            (start_failed.code, start_failed.status, start_failed.message.as_str()),
            (
                "RestoreFailed",
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not start the restore (size_unknown)"
            )
        );

        let failed = ControlError::failed("store");
        assert_eq!((failed.code, failed.status), ("BackupControlFailed", StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(failed.message, "could not persist the backup control state (store)");
    }
}
