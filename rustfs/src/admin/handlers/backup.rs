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

//! Google Drive backup admin routes: `GET /v3/backup/status`, the control routes
//! `POST /v3/backup/{reconcile,pause,resume}`, and restore (`POST /v3/backup/restore`,
//! `POST /v3/backup/restore/cancel`, `GET /v3/backup/restore/status`). Responses carry counts and labels only, never
//! credentials, object keys or Drive file IDs. The TTL lifecycle helper `PUT /v3/backup/lifecycle`
//! lives with the tier handlers.

use crate::admin::auth::authorize_admin_request;
use crate::admin::handlers::admin_json_response;
use crate::admin::router::{AdminOperation, Operation, S3Router};
use crate::admin::runtime_sources::{
    BackupControl, ControlError, backup_restore_status, backup_status, cancel_backup_restore, control_backup,
    start_backup_restore,
};
use crate::admin::storage_api::s3::{Body, S3Error, S3ErrorCode, S3Request, S3Response, S3Result};
use crate::admin::utils::read_compatible_admin_body;
use crate::server::ADMIN_PREFIX;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_policy::policy::action::{Action, AdminAction};
use serde_json::json;
use tracing::info;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_BACKUP: &str = "backup_gdrive";
const EVENT_ADMIN_BACKUP_CONTROL: &str = "admin_backup_control";
const EVENT_ADMIN_BACKUP_RESTORE: &str = "admin_backup_restore";

pub fn register_backup_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/backup/status").as_str(),
        AdminOperation(&BackupStatusHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/backup/reconcile").as_str(),
        AdminOperation(&BackupReconcileHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/backup/pause").as_str(),
        AdminOperation(&BackupPauseHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/backup/resume").as_str(),
        AdminOperation(&BackupResumeHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/backup/restore").as_str(),
        AdminOperation(&BackupRestoreHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/backup/restore/cancel").as_str(),
        AdminOperation(&BackupRestoreCancelHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/backup/restore/status").as_str(),
        AdminOperation(&BackupRestoreStatusHandler {}),
    )?;
    Ok(())
}

fn control_error(err: ControlError) -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::Custom(err.code.into()), err.message);
    error.set_status_code(err.status);
    error
}

/// Run `action` as the authorized caller and answer with `body` on success.
async fn run_control(
    req: &S3Request<Body>,
    action: BackupControl,
    operation: &'static str,
    status: StatusCode,
    body: serde_json::Value,
) -> S3Result<S3Response<(StatusCode, Body)>> {
    let cred = authorize_admin_request(req, vec![Action::AdminAction(AdminAction::BackupControlAction)]).await?;
    control_backup(action).await.map_err(control_error)?;
    info!(
        event = EVENT_ADMIN_BACKUP_CONTROL,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_BACKUP,
        result = operation,
        "admin backup control"
    );
    admin_json_response(req.uri.path(), &cred.secret_key, status, &body)
}

/// `GET /v3/backup/status`: this node's backup counters, last pass, budget and pause flag.
pub struct BackupStatusHandler {}

#[async_trait::async_trait]
impl Operation for BackupStatusHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupStatusAction)]).await?;
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::OK, &backup_status())
    }
}

/// `POST /v3/backup/reconcile`: ask this node for a reconcile pass now (202; it does work only as the leader).
pub struct BackupReconcileHandler {}

#[async_trait::async_trait]
impl Operation for BackupReconcileHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        run_control(
            &req,
            BackupControl::Reconcile,
            "reconcile_requested",
            StatusCode::ACCEPTED,
            json!({ "result": "accepted" }),
        )
        .await
    }
}

/// `POST /v3/backup/pause`: pause the backup cluster-wide. Idempotent.
pub struct BackupPauseHandler {}

#[async_trait::async_trait]
impl Operation for BackupPauseHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        run_control(&req, BackupControl::Pause, "paused", StatusCode::OK, json!({ "paused": true })).await
    }
}

/// `POST /v3/backup/resume`: resume a paused backup cluster-wide and start a pass. Idempotent.
pub struct BackupResumeHandler {}

#[async_trait::async_trait]
impl Operation for BackupResumeHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        run_control(&req, BackupControl::Resume, "resumed", StatusCode::OK, json!({ "paused": false })).await
    }
}

/// `POST /v3/backup/restore`: start restoring a bucket from Drive in the background (202 with the
/// initial status). Body: `{"bucket", "prefix"?, "target_bucket"?, "overwrite"?, "source_deployment_id"?}`.
pub struct BackupRestoreHandler {}

#[async_trait::async_trait]
impl Operation for BackupRestoreHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupRestoreAction)]).await?;
        let body = read_compatible_admin_body(req.input, MAX_ADMIN_REQUEST_BODY_SIZE, req.uri.path(), &cred.secret_key).await?;
        let status = start_backup_restore(&body).await.map_err(control_error)?;
        info!(
            event = EVENT_ADMIN_BACKUP_RESTORE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_BACKUP,
            result = "started",
            "admin backup restore"
        );
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::ACCEPTED, &status)
    }
}

/// `POST /v3/backup/restore/cancel`: ask the running restore to stop (202 with the current status).
/// Objects already restored stay; 409 when no restore is running.
pub struct BackupRestoreCancelHandler {}

#[async_trait::async_trait]
impl Operation for BackupRestoreCancelHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupRestoreAction)]).await?;
        let status = cancel_backup_restore().await.map_err(control_error)?;
        info!(
            event = EVENT_ADMIN_BACKUP_RESTORE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_BACKUP,
            result = "cancel_requested",
            "admin backup restore"
        );
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::ACCEPTED, &status)
    }
}

/// `GET /v3/backup/restore/status`: progress of the latest restore (`{"state":"idle"}` before the first).
pub struct BackupRestoreStatusHandler {}

#[async_trait::async_trait]
impl Operation for BackupRestoreStatusHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupRestoreAction)]).await?;
        let status = backup_restore_status().await.map_err(control_error)?;
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::OK, &status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, Uri};

    fn credential_less_request(method: Method, uri: &'static str) -> S3Request<Body> {
        S3Request {
            input: Body::empty(),
            method,
            uri: Uri::from_static(uri),
            headers: HeaderMap::new(),
            extensions: http::Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    async fn every_backup_route_refuses_a_request_without_credentials() {
        let operations: [(&dyn Operation, Method, &'static str); 7] = [
            (&BackupStatusHandler {}, Method::GET, "/rustfs/admin/v3/backup/status"),
            (&BackupReconcileHandler {}, Method::POST, "/rustfs/admin/v3/backup/reconcile"),
            (&BackupPauseHandler {}, Method::POST, "/rustfs/admin/v3/backup/pause"),
            (&BackupResumeHandler {}, Method::POST, "/rustfs/admin/v3/backup/resume"),
            (&BackupRestoreHandler {}, Method::POST, "/rustfs/admin/v3/backup/restore"),
            (&BackupRestoreCancelHandler {}, Method::POST, "/rustfs/admin/v3/backup/restore/cancel"),
            (&BackupRestoreStatusHandler {}, Method::GET, "/rustfs/admin/v3/backup/restore/status"),
        ];
        for (operation, method, uri) in operations {
            let err = operation
                .call(credential_less_request(method, uri), Params::new())
                .await
                .expect_err("a backup admin request without credentials must fail");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest, "{uri}");
            assert_eq!(err.message(), Some("get cred failed"), "{uri}");
        }
    }

    #[test]
    fn handlers_authorize_with_the_status_or_control_action_only() {
        let production = include_str!("backup.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");

        let status = production
            .split_once("impl Operation for BackupStatusHandler")
            .expect("status handler")
            .1
            .split("\n/// ")
            .next()
            .expect("status handler body");
        assert_eq!(status.matches("authorize_admin_request(").count(), 1);
        assert!(status.contains("AdminAction::BackupStatusAction"));
        assert!(!status.contains("BackupControlAction") && !status.contains("BackupRestoreAction"));

        // Every control route funnels through run_control, which is the only place the control action appears.
        assert_eq!(production.matches("AdminAction::BackupControlAction").count(), 1);
        // The restore routes are the only users of the restore action, and they never take a weaker one.
        assert_eq!(production.matches("AdminAction::BackupRestoreAction").count(), 3);
        assert_eq!(production.matches("authorize_admin_request(").count(), 5);
        for handler in [
            "BackupRestoreHandler",
            "BackupRestoreCancelHandler",
            "BackupRestoreStatusHandler",
        ] {
            let body = production
                .split_once(&format!("impl Operation for {handler}"))
                .unwrap_or_else(|| panic!("{handler} should exist"))
                .1
                .split("\n/// ")
                .next()
                .expect("handler body");
            assert_eq!(body.matches("authorize_admin_request(").count(), 1, "{handler}");
            assert!(body.contains("AdminAction::BackupRestoreAction"), "{handler}");
            assert!(!body.contains("BackupStatusAction") && !body.contains("BackupControlAction"), "{handler}");
        }
        for handler in ["BackupReconcileHandler", "BackupPauseHandler", "BackupResumeHandler"] {
            let body = production
                .split_once(&format!("impl Operation for {handler}"))
                .unwrap_or_else(|| panic!("{handler} should exist"))
                .1
                .split("\n/// ")
                .next()
                .expect("handler body");
            assert!(body.contains("run_control("), "{handler} must authorize through run_control");
            assert!(!body.contains("BackupStatusAction"), "{handler} must not accept the read-only action");
        }
    }

    #[test]
    fn a_refusal_becomes_a_custom_s3_error_with_its_status() {
        let err = control_error(ControlError {
            code: "BackupPaused",
            status: StatusCode::CONFLICT,
            message: "paused".to_string(),
        });
        assert_eq!(err.code(), &S3ErrorCode::Custom("BackupPaused".into()));
        assert_eq!(err.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(err.message(), Some("paused"));
    }

    #[tokio::test]
    async fn controls_without_a_running_service_are_refused_before_any_state_change() {
        // No credentials reach the gate in a unit test, so the not-running path is pinned at the seam.
        let err = control_backup(BackupControl::Pause).await.expect_err("no service is running");
        assert_eq!((err.code, err.status), ("BackupNotRunning", StatusCode::BAD_REQUEST));
        assert_eq!(backup_status(), json!({ "enabled": false }));
    }
}
