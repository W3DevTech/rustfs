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

//! Google Drive backup admin routes: `GET /v3/backup/status`, the read-only console views
//! `GET /v3/backup/config` and `GET /v3/backup/objects`, the control routes
//! `POST /v3/backup/{reconcile,pause,resume}`, and restore (`POST /v3/backup/restore`,
//! `POST /v3/backup/restore/cancel`, `GET /v3/backup/restore/status`). Responses carry counts and labels only, never
//! credentials; only `/v3/backup/objects` names object keys and Drive file IDs, and it is authorized
//! by the same read-only status action. The TTL lifecycle helper `PUT /v3/backup/lifecycle`
//! lives with the tier handlers.

use crate::admin::auth::authorize_admin_request;
use crate::admin::handlers::admin_json_response;
use crate::admin::router::{AdminOperation, Operation, S3Router};
use crate::admin::runtime_sources::{
    BackupControl, ControlError, ObjectsQuery, backup_config_document, backup_objects_document, backup_restore_status,
    backup_status, cancel_backup_restore, control_backup, current_tier_config_handle, start_backup_restore,
};
use crate::admin::storage_api::s3::{self, Body, S3Error, S3ErrorCode, S3Request, S3Response, S3Result};
use crate::admin::storage_api::tier::{TierConfig, TierType};
use crate::admin::utils::read_compatible_admin_body;
use crate::server::ADMIN_PREFIX;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_policy::policy::action::{Action, AdminAction};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::{info, warn};

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_BACKUP: &str = "backup_gdrive";
const EVENT_ADMIN_BACKUP_CONTROL: &str = "admin_backup_control";
const EVENT_ADMIN_BACKUP_RESTORE: &str = "admin_backup_restore";
const EVENT_ADMIN_BACKUP_INVENTORY: &str = "admin_backup_inventory";

/// Page size of `GET /v3/backup/objects` when `max-keys` is absent, and its ceiling.
const DEFAULT_OBJECTS_MAX_KEYS: u16 = 100;
const MAX_OBJECTS_MAX_KEYS: u16 = 1000;

pub fn register_backup_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/backup/status").as_str(),
        AdminOperation(&BackupStatusHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/backup/config").as_str(),
        AdminOperation(&BackupConfigHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/backup/objects").as_str(),
        AdminOperation(&BackupObjectsHandler {}),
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

/// A configured Google Drive ILM tier as the console sees it: the Drive location, never the credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct DriveTierView {
    name: String,
    shared_drive_id: String,
    folder_id: String,
    prefix: String,
}

/// Every Google Drive tier among `configs`, by name. A `TierGDrive` carries the service-account key, so
/// the view is built field by field from the location fields only.
fn drive_tiers(configs: &[TierConfig]) -> Vec<DriveTierView> {
    let mut tiers: Vec<DriveTierView> = configs
        .iter()
        .filter(|config| config.tier_type == TierType::GDrive)
        .filter_map(|config| {
            let backend = config.gdrive.as_ref()?;
            Some(DriveTierView {
                name: if config.name.is_empty() {
                    backend.name.clone()
                } else {
                    config.name.clone()
                },
                shared_drive_id: backend.shared_drive_id.clone(),
                folder_id: backend.folder_id.clone(),
                prefix: backend.prefix.clone(),
            })
        })
        .collect();
    tiers.sort_by(|a, b| a.name.cmp(&b.name));
    tiers
}

/// The effective backup configuration with the configured Drive tiers appended.
fn config_response(mut document: Value, tiers: Vec<DriveTierView>) -> Value {
    if let Value::Object(fields) = &mut document {
        fields.insert("tiers".to_string(), serde_json::to_value(tiers).unwrap_or_else(|_| json!([])));
    }
    document
}

/// `GET /v3/backup/config`: the effective Drive backup settings of this node (no secrets) and the Drive tiers.
pub struct BackupConfigHandler {}

#[async_trait::async_trait]
impl Operation for BackupConfigHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupStatusAction)]).await?;
        let tiers = {
            let handle = current_tier_config_handle();
            let manager = handle.read().await;
            drive_tiers(&manager.list_tiers())
        };
        let body = config_response(backup_config_document().await, tiers);
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::OK, &body)
    }
}

#[derive(Debug, Default, Deserialize)]
struct ObjectsParams {
    bucket: Option<String>,
    prefix: Option<String>,
    marker: Option<String>,
    #[serde(rename = "max-keys")]
    max_keys: Option<String>,
}

/// Validate the query of `GET /v3/backup/objects`: `bucket` is required and `max-keys` is 1..=1000.
fn parse_objects_query(query: Option<&str>) -> S3Result<ObjectsQuery> {
    let params: ObjectsParams = serde_urlencoded::from_str(query.unwrap_or_default())
        .map_err(|_| s3::error(S3ErrorCode::InvalidArgument, "the query string could not be decoded"))?;
    let bucket = params
        .bucket
        .filter(|bucket| !bucket.is_empty())
        .ok_or_else(|| s3::error(S3ErrorCode::InvalidArgument, "bucket is required"))?;
    let max_keys = match params.max_keys.as_deref() {
        None | Some("") => DEFAULT_OBJECTS_MAX_KEYS,
        Some(value) => value
            .parse::<u16>()
            .ok()
            .filter(|keys| (1..=MAX_OBJECTS_MAX_KEYS).contains(keys))
            .ok_or_else(|| {
                s3::error(
                    S3ErrorCode::InvalidArgument,
                    format!("max-keys must be an integer between 1 and {MAX_OBJECTS_MAX_KEYS}"),
                )
            })?,
    };
    Ok(ObjectsQuery {
        bucket,
        prefix: params.prefix.unwrap_or_default(),
        marker: params.marker.filter(|marker| !marker.is_empty()),
        max_keys,
    })
}

/// `GET /v3/backup/objects`: where the latest version of each object of a bucket lives (disk, disk and Drive
/// backup, or the Drive tier only). Authorized by the read-only status action.
pub struct BackupObjectsHandler {}

#[async_trait::async_trait]
impl Operation for BackupObjectsHandler {
    async fn call(&self, req: S3Request<Body>, _params: Params<'_, '_>) -> S3Result<S3Response<(StatusCode, Body)>> {
        let cred = authorize_admin_request(&req, vec![Action::AdminAction(AdminAction::BackupStatusAction)]).await?;
        let query = parse_objects_query(req.uri.query())?;
        let body = backup_objects_document(&query).await.map_err(|err| {
            if err.status.is_server_error() {
                warn!(
                    event = EVENT_ADMIN_BACKUP_INVENTORY,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_BACKUP,
                    result = err.code,
                    "admin backup inventory"
                );
            }
            control_error(err)
        })?;
        admin_json_response(req.uri.path(), &cred.secret_key, StatusCode::OK, &body)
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
        let operations: [(&dyn Operation, Method, &'static str); 9] = [
            (&BackupStatusHandler {}, Method::GET, "/rustfs/admin/v3/backup/status"),
            (&BackupConfigHandler {}, Method::GET, "/rustfs/admin/v3/backup/config"),
            (&BackupObjectsHandler {}, Method::GET, "/rustfs/admin/v3/backup/objects?bucket=photos"),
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
        assert_eq!(production.matches("authorize_admin_request(").count(), 7);
        // The two console views are read-only: they take the status action and no stronger one.
        for handler in ["BackupConfigHandler", "BackupObjectsHandler"] {
            let body = production
                .split_once(&format!("impl Operation for {handler}"))
                .unwrap_or_else(|| panic!("{handler} should exist"))
                .1
                .split("\n/// ")
                .next()
                .expect("handler body");
            assert_eq!(body.matches("authorize_admin_request(").count(), 1, "{handler}");
            assert!(body.contains("AdminAction::BackupStatusAction"), "{handler}");
            assert!(
                !body.contains("BackupControlAction") && !body.contains("BackupRestoreAction"),
                "{handler}"
            );
        }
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

    /// Fake key body with its PEM markers assembled at run time, so no key-shaped literal sits in the source.
    fn key_material() -> String {
        format!("-----{} PRIVATE KEY-----\nSECRETKEYMATERIAL\n-----{} PRIVATE KEY-----\n", "BEGIN", "END")
    }

    fn drive_tier(name: &str, shared_drive: &str, folder: &str, prefix: &str) -> TierConfig {
        let creds =
            serde_json::json!({ "client_email": "t@p.iam.gserviceaccount.com", "private_key": key_material() }).to_string();
        serde_json::from_value(json!({
            "type": "gdrive",
            "Name": name,
            "gdrive": {
                "name": name,
                "creds": creds,
                "sharedDriveId": shared_drive,
                "folderId": folder,
                "prefix": prefix,
            },
        }))
        .expect("a drive tier config deserializes")
    }

    #[test]
    fn only_drive_tiers_are_listed_by_name_without_their_credentials() {
        let other = TierConfig {
            tier_type: TierType::S3,
            name: "WARM".to_string(),
            ..Default::default()
        };
        let configs = [
            drive_tier("ZETA-DRIVE", "0Azeta", "", "z/"),
            other,
            drive_tier("COLD-DRIVE", "0Acold", "folder1", ""),
        ];
        let tiers = drive_tiers(&configs);
        assert_eq!(
            tiers,
            vec![
                DriveTierView {
                    name: "COLD-DRIVE".into(),
                    shared_drive_id: "0Acold".into(),
                    folder_id: "folder1".into(),
                    prefix: String::new()
                },
                DriveTierView {
                    name: "ZETA-DRIVE".into(),
                    shared_drive_id: "0Azeta".into(),
                    folder_id: String::new(),
                    prefix: "z/".into()
                },
            ]
        );
        let body = config_response(json!({ "enabled": false }), tiers).to_string();
        for forbidden in ["private_key", "PRIVATE KEY", "SECRETKEYMATERIAL", "creds", "client_email"] {
            assert!(!body.contains(forbidden), "response leaks {forbidden}: {body}");
        }
        assert!(body.contains("\"tiers\"") && body.contains("COLD-DRIVE"));
    }

    #[test]
    fn config_response_lists_no_tiers_as_an_empty_array() {
        let body = config_response(json!({ "enabled": false }), Vec::new());
        assert_eq!(body, json!({ "enabled": false, "tiers": [] }));
    }

    #[test]
    fn objects_query_requires_a_bucket_and_defaults_the_page_size() {
        let query = parse_objects_query(Some("bucket=photos")).expect("bucket alone is valid");
        assert_eq!(
            query,
            ObjectsQuery {
                bucket: "photos".into(),
                prefix: String::new(),
                marker: None,
                max_keys: 100
            }
        );
        let query = parse_objects_query(Some("bucket=photos&prefix=2024%2F&marker=2024%2Fa.jpg&max-keys=1000"))
            .expect("full query is valid");
        assert_eq!(
            (query.prefix.as_str(), query.marker.as_deref(), query.max_keys),
            ("2024/", Some("2024/a.jpg"), 1000)
        );
        assert_eq!(parse_objects_query(Some("bucket=b&marker=")).expect("empty marker").marker, None);
        assert_eq!(parse_objects_query(Some("bucket=b&max-keys=1")).expect("one key").max_keys, 1);
    }

    #[test]
    fn objects_query_rejects_a_missing_bucket_and_out_of_range_page_sizes() {
        for query in [
            None,
            Some(""),
            Some("prefix=a"),
            Some("bucket="),
            Some("bucket=b&max-keys=0"),
            Some("bucket=b&max-keys=1001"),
            Some("bucket=b&max-keys=-1"),
            Some("bucket=b&max-keys=abc"),
            Some("bucket=b&max-keys=70000"),
        ] {
            let err = parse_objects_query(query).expect_err("an invalid objects query must be refused");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{query:?}");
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
