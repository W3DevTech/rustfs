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

//! Read-only view of the backup configuration a node runs with, for the admin API.
//!
//! The view carries settings and the public identity of the service account (its e-mail and project),
//! never the key: [`service_account_identity`] parses the credentials JSON and keeps two fields only.

use crate::config::{BackupConfig, BucketSelector};
use crate::layout::deployment_folder_name;
use rustfs_config::server_config::KVS;
use rustfs_config::{
    BACKUP_GDRIVE_CREDENTIALS_SECRET, ENABLE_KEY, ENV_BACKUP_GDRIVE_CREDENTIALS_FILE, ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET,
    ENV_BACKUP_GDRIVE_ENABLE,
};
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;

const DRIVE_FOLDER_URL: &str = "https://drive.google.com/drive/folders/";

/// Where the enable flag and credentials of the running configuration came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SettingsSource {
    Env,
    Config,
    Default,
}

/// The effective configuration without any secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigView {
    pub enabled: bool,
    pub running: bool,
    pub credentials_configured: bool,
    pub service_account_email: String,
    pub project_id: String,
    pub shared_drive_id: String,
    pub root_folder_id: String,
    pub deployment_folder: String,
    pub drive_url: String,
    pub buckets: Vec<String>,
    pub reconcile_interval_secs: u64,
    pub gc_interval_secs: u64,
    pub delete_retention_days: u64,
    pub max_daily_upload_bytes: u64,
    pub workers: usize,
    pub qps: u32,
    pub settings_source: SettingsSource,
    pub restart_required_to_change: bool,
}

impl ConfigView {
    /// The view of a node where backup is not configured: nothing enabled, defaults elsewhere.
    pub fn unconfigured(enabled: bool, source: SettingsSource) -> Self {
        use rustfs_config::{
            DEFAULT_BACKUP_GDRIVE_BUCKETS, DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS, DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
            DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, DEFAULT_BACKUP_GDRIVE_QPS,
            DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS, DEFAULT_BACKUP_GDRIVE_WORKERS,
        };
        Self {
            enabled,
            running: false,
            credentials_configured: false,
            service_account_email: String::new(),
            project_id: String::new(),
            shared_drive_id: String::new(),
            root_folder_id: String::new(),
            deployment_folder: String::new(),
            drive_url: String::new(),
            buckets: vec![DEFAULT_BACKUP_GDRIVE_BUCKETS.to_string()],
            reconcile_interval_secs: DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
            gc_interval_secs: DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
            delete_retention_days: DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
            max_daily_upload_bytes: DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
            workers: DEFAULT_BACKUP_GDRIVE_WORKERS,
            qps: DEFAULT_BACKUP_GDRIVE_QPS,
            settings_source: source,
            restart_required_to_change: true,
        }
    }

    /// The view of a resolved (enabled) configuration. Not yet marked running.
    pub fn from_config(config: &BackupConfig, source: SettingsSource) -> Self {
        let (service_account_email, project_id) = service_account_identity(config.credentials.expose());
        let base = config.base_folder_id();
        Self {
            enabled: true,
            running: false,
            credentials_configured: !config.credentials.expose().trim().is_empty(),
            service_account_email,
            project_id,
            shared_drive_id: config.shared_drive_id.clone(),
            root_folder_id: config.root_folder_id.clone().unwrap_or_default(),
            deployment_folder: deployment_folder_name(&config.deployment_id),
            drive_url: if base.is_empty() {
                String::new()
            } else {
                format!("{DRIVE_FOLDER_URL}{base}")
            },
            buckets: match &config.buckets {
                BucketSelector::All => vec!["*".to_string()],
                BucketSelector::Only(names) => names.iter().cloned().collect(),
            },
            reconcile_interval_secs: config.reconcile_interval.as_secs(),
            gc_interval_secs: config.gc_interval.as_secs(),
            delete_retention_days: config.delete_retention_days,
            max_daily_upload_bytes: config.max_daily_upload_bytes,
            workers: config.workers,
            qps: config.qps,
            settings_source: source,
            restart_required_to_change: true,
        }
    }
}

/// The two public fields of a service-account key. Everything else in the JSON, the private key above all,
/// is dropped by the parse and never held.
#[derive(Deserialize)]
struct ServiceAccountIdentity {
    #[serde(default)]
    client_email: String,
    #[serde(default)]
    project_id: String,
}

/// `(client_email, project_id)` of a service-account key JSON; empty strings when it cannot be parsed.
pub fn service_account_identity(credentials_json: &str) -> (String, String) {
    serde_json::from_str::<ServiceAccountIdentity>(credentials_json)
        .map(|identity| (identity.client_email, identity.project_id))
        .unwrap_or_default()
}

fn env_set(env: &(dyn Fn(&str) -> Option<String> + Sync), key: &str) -> bool {
    env(key).is_some_and(|value| !value.trim().is_empty())
}

fn stored_set(stored: Option<&KVS>, key: &str) -> bool {
    stored
        .and_then(|kvs| kvs.lookup(key))
        .is_some_and(|value| !value.trim().is_empty())
}

/// Best effort: `env` when the enable flag or the credentials come from an environment variable, `config`
/// when the stored subsystem supplies them, else `default`.
pub fn detect_settings_source(stored: Option<&KVS>, env: &(dyn Fn(&str) -> Option<String> + Sync)) -> SettingsSource {
    if env_set(env, ENV_BACKUP_GDRIVE_ENABLE)
        || env_set(env, ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET)
        || env_set(env, ENV_BACKUP_GDRIVE_CREDENTIALS_FILE)
    {
        SettingsSource::Env
    } else if stored_set(stored, ENABLE_KEY) || stored_set(stored, BACKUP_GDRIVE_CREDENTIALS_SECRET) {
        SettingsSource::Config
    } else {
        SettingsSource::Default
    }
}

static INSTALLED_VIEW: OnceLock<ConfigView> = OnceLock::new();

/// Remember the view of the configuration the service started with. Returns `false` if one was already installed.
pub fn install_config_view(view: ConfigView) -> bool {
    INSTALLED_VIEW.set(view).is_ok()
}

/// The view of this node's backup configuration. A started service reports the configuration it runs with;
/// otherwise the stored and environment settings are resolved now, so a node whose backup is disabled or
/// misconfigured still says why it is not running.
pub async fn effective_config_view(deployment_id: &str, stored: Option<&KVS>) -> ConfigView {
    effective_config_view_with(deployment_id, stored, &|key| rustfs_utils::get_env_opt_str(key)).await
}

/// [`effective_config_view`] with an explicit environment.
pub async fn effective_config_view_with(
    deployment_id: &str,
    stored: Option<&KVS>,
    env: &(dyn Fn(&str) -> Option<String> + Sync),
) -> ConfigView {
    let running = crate::installed_service().is_some();
    if let Some(view) = INSTALLED_VIEW.get() {
        let mut view = view.clone();
        view.running = running;
        return view;
    }
    let source = detect_settings_source(stored, env);
    let mut view = match BackupConfig::resolve_with(deployment_id, stored, env).await {
        Ok(Some(config)) => ConfigView::from_config(&config, source),
        // Disabled, or enabled with settings that do not resolve: either way no usable configuration.
        Ok(None) => ConfigView::unconfigured(false, source),
        Err(_) => ConfigView::unconfigured(enable_requested(stored, env), source),
    };
    view.running = running;
    view
}

fn enable_requested(stored: Option<&KVS>, env: &(dyn Fn(&str) -> Option<String> + Sync)) -> bool {
    use rustfs_config::EnableState;
    use std::str::FromStr;
    env(ENV_BACKUP_GDRIVE_ENABLE)
        .filter(|value| !value.trim().is_empty())
        .or_else(|| stored.and_then(|kvs| kvs.lookup(ENABLE_KEY)))
        .and_then(|value| EnableState::from_str(value.trim()).ok())
        .is_some_and(|state| state.is_enabled())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Secret;
    use std::time::Duration;

    /// Fake key body with its PEM markers assembled at run time, so no key-shaped literal sits in the source.
    fn fake_private_key() -> String {
        format!(
            "-----{} PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----{} PRIVATE KEY-----\n",
            "BEGIN", "END"
        )
    }

    fn key_json() -> String {
        serde_json::json!({
            "type": "service_account",
            "project_id": "proj-1",
            "private_key_id": "abc123",
            "private_key": fake_private_key(),
            "client_email": "backup@proj-1.iam.gserviceaccount.com",
            "client_id": "1234567890",
            "token_uri": "https://oauth2.googleapis.com/token",
        })
        .to_string()
    }

    fn config(root: Option<&str>, buckets: BucketSelector) -> BackupConfig {
        BackupConfig {
            credentials: Secret::new(key_json()),
            shared_drive_id: "0ABLdrive".to_string(),
            root_folder_id: root.map(str::to_string),
            deployment_id: "dep-1".to_string(),
            buckets,
            reconcile_interval: Duration::from_secs(60),
            gc_interval: Duration::from_secs(604_800),
            delete_retention_days: 30,
            max_daily_upload_bytes: 751_619_276_800,
            workers: 4,
            qps: 10,
        }
    }

    #[test]
    fn identity_keeps_the_public_fields_only() {
        let (email, project) = service_account_identity(&key_json());
        assert_eq!((email.as_str(), project.as_str()), ("backup@proj-1.iam.gserviceaccount.com", "proj-1"));
        assert_eq!(service_account_identity("not json"), (String::new(), String::new()));
        assert_eq!(service_account_identity("{}"), (String::new(), String::new()));
    }

    #[test]
    fn the_serialized_view_never_carries_the_key() {
        let view = ConfigView::from_config(&config(None, BucketSelector::All), SettingsSource::Env);
        let json = serde_json::to_string(&view).expect("view serializes");
        for forbidden in [
            "private_key",
            "PRIVATE KEY",
            "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
            "abc123",
            "token_uri",
            "client_id",
        ] {
            assert!(!json.contains(forbidden), "response leaks {forbidden}: {json}");
        }
        assert!(json.contains("backup@proj-1.iam.gserviceaccount.com"));
    }

    #[test]
    fn view_reports_the_resolved_settings() {
        let view = ConfigView::from_config(&config(None, BucketSelector::All), SettingsSource::Env);
        assert!(view.enabled && !view.running && view.credentials_configured && view.restart_required_to_change);
        assert_eq!(view.shared_drive_id, "0ABLdrive");
        assert_eq!(view.root_folder_id, "");
        assert_eq!(view.deployment_folder, "rustfs-dep-1");
        assert_eq!(view.drive_url, "https://drive.google.com/drive/folders/0ABLdrive");
        assert_eq!(view.buckets, vec!["*".to_string()]);
        assert_eq!(
            (view.reconcile_interval_secs, view.gc_interval_secs, view.delete_retention_days),
            (60, 604_800, 30)
        );
        assert_eq!((view.max_daily_upload_bytes, view.workers, view.qps), (751_619_276_800, 4, 10));

        let view = ConfigView::from_config(
            &config(Some("folder9"), BucketSelector::parse("photos, docs").expect("selector")),
            SettingsSource::Config,
        );
        assert_eq!(view.root_folder_id, "folder9");
        assert_eq!(view.drive_url, "https://drive.google.com/drive/folders/folder9");
        assert_eq!(view.buckets, vec!["docs".to_string(), "photos".to_string()]);
        let json = serde_json::to_value(&view).expect("view serializes");
        assert_eq!(json["settings_source"], "config");
    }

    #[test]
    fn unconfigured_view_has_empty_identity_and_default_settings() {
        let view = ConfigView::unconfigured(false, SettingsSource::Default);
        assert!(!view.enabled && !view.running && !view.credentials_configured);
        assert_eq!(
            (
                view.service_account_email.as_str(),
                view.drive_url.as_str(),
                view.deployment_folder.as_str()
            ),
            ("", "", "")
        );
        assert_eq!(view.buckets, vec!["*".to_string()]);
        assert!(view.restart_required_to_change);
    }

    fn stored(pairs: &[(&str, &str)]) -> KVS {
        let mut kvs = KVS::new();
        for (key, value) in pairs {
            kvs.insert((*key).to_string(), (*value).to_string());
        }
        kvs
    }

    #[test]
    fn settings_source_prefers_the_environment_then_the_stored_config() {
        let none = |_: &str| None;
        let env_on = |key: &str| (key == "RUSTFS_BACKUP_GDRIVE_ENABLE").then(|| "on".to_string());
        let cfg = stored(&[("enable", "on")]);
        assert_eq!(detect_settings_source(None, &none), SettingsSource::Default);
        assert_eq!(detect_settings_source(Some(&cfg), &none), SettingsSource::Config);
        assert_eq!(detect_settings_source(Some(&cfg), &env_on), SettingsSource::Env);
        assert_eq!(detect_settings_source(Some(&stored(&[("enable", "off")])), &none), SettingsSource::Config);
    }

    #[tokio::test]
    async fn without_a_started_service_the_view_is_resolved_from_the_settings() {
        // No test in this crate installs a view; a service may be installed by other tests, so `running` is not asserted.
        let none = |_: &str| None;
        let view = effective_config_view_with("dep-1", None, &none).await;
        assert!(!view.enabled && !view.credentials_configured);

        // Enabled but without credentials: not running, and the view says it was asked to run.
        let cfg = stored(&[("enable", "on"), ("shared_drive_id", "0Adrive")]);
        let view = effective_config_view_with("dep-1", Some(&cfg), &none).await;
        assert!(view.enabled && !view.credentials_configured);
        assert_eq!(view.settings_source, SettingsSource::Config);

        let cfg = stored(&[
            ("enable", "on"),
            ("shared_drive_id", "0Adrive"),
            ("credentials_secret", &key_json()),
        ]);
        let view = effective_config_view_with("dep-1", Some(&cfg), &none).await;
        assert!(view.enabled && view.credentials_configured);
        assert_eq!(view.service_account_email, "backup@proj-1.iam.gserviceaccount.com");
        assert_eq!(view.deployment_folder, "rustfs-dep-1");
    }
}
