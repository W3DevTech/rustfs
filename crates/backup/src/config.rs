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

//! Backup service configuration: the stored `backup_gdrive` admin config subsystem, overridden by
//! `RUSTFS_BACKUP_GDRIVE_*` environment variables.

use crate::error::BackupError;
use rustfs_config::server_config::KVS;
use rustfs_config::{
    BACKUP_GDRIVE_BUCKETS, BACKUP_GDRIVE_CREDENTIALS_SECRET, BACKUP_GDRIVE_DELETE_RETENTION_DAYS, BACKUP_GDRIVE_GC_INTERVAL,
    BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, BACKUP_GDRIVE_QPS, BACKUP_GDRIVE_RECONCILE_INTERVAL, BACKUP_GDRIVE_ROOT_FOLDER_ID,
    BACKUP_GDRIVE_SHARED_DRIVE_ID, BACKUP_GDRIVE_WORKERS, DEFAULT_BACKUP_GDRIVE_BUCKETS,
    DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS, DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
    DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, DEFAULT_BACKUP_GDRIVE_QPS, DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
    DEFAULT_BACKUP_GDRIVE_WORKERS, ENABLE_KEY, ENV_BACKUP_GDRIVE_BUCKETS, ENV_BACKUP_GDRIVE_CREDENTIALS_FILE,
    ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET, ENV_BACKUP_GDRIVE_DELETE_RETENTION_DAYS, ENV_BACKUP_GDRIVE_ENABLE,
    ENV_BACKUP_GDRIVE_GC_INTERVAL_SECS, ENV_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, ENV_BACKUP_GDRIVE_QPS,
    ENV_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS, ENV_BACKUP_GDRIVE_ROOT_FOLDER_ID, ENV_BACKUP_GDRIVE_SHARED_DRIVE_ID,
    ENV_BACKUP_GDRIVE_WORKERS, EnableState,
};
use std::collections::BTreeSet;
use std::str::FromStr;
use std::time::Duration;

const MIN_RECONCILE_INTERVAL: Duration = Duration::from_secs(60);
const MIN_GC_INTERVAL: Duration = Duration::from_secs(60 * 60);
const MAX_WORKERS: usize = 64;
/// Largest request rate the client accepts; Drive's per-user quota is far above it.
const MAX_QPS: u32 = 1_000;

/// Service-account key. `Debug` never prints it.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret([redacted])")
    }
}

/// Which buckets are backed up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BucketSelector {
    All,
    Only(BTreeSet<String>),
}

impl BucketSelector {
    /// `*` selects every bucket; otherwise a comma-separated list of names.
    pub fn parse(value: &str) -> Result<Self, BackupError> {
        let value = value.trim();
        if value == "*" {
            return Ok(Self::All);
        }
        let names: BTreeSet<String> = value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect();
        if names.is_empty() || names.contains("*") {
            return Err(BackupError::Config(
                "buckets must be `*` or a comma-separated list of bucket names".to_string(),
            ));
        }
        Ok(Self::Only(names))
    }

    pub fn includes(&self, bucket: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only(names) => names.contains(bucket),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BackupConfig {
    pub credentials: Secret,
    pub shared_drive_id: String,
    /// Folder inside the Shared Drive; `None` uses the Shared Drive root.
    pub root_folder_id: Option<String>,
    pub deployment_id: String,
    pub buckets: BucketSelector,
    pub reconcile_interval: Duration,
    /// Time between delete-GC sweeps.
    pub gc_interval: Duration,
    pub delete_retention_days: u64,
    pub max_daily_upload_bytes: u64,
    pub workers: usize,
    pub qps: u32,
}

impl BackupConfig {
    /// Folder the backup tree hangs from.
    pub fn base_folder_id(&self) -> &str {
        self.root_folder_id.as_deref().unwrap_or(&self.shared_drive_id)
    }

    /// Settings from the stored `backup_gdrive` config, each overridden by its environment variable.
    /// `Ok(None)` when the service is disabled.
    pub async fn resolve(deployment_id: &str, stored: Option<&KVS>) -> Result<Option<Self>, BackupError> {
        Self::resolve_with(deployment_id, stored, &|key| rustfs_utils::get_env_opt_str(key)).await
    }

    /// [`Self::resolve`] with an explicit environment, so tests need not touch the process environment.
    pub async fn resolve_with(
        deployment_id: &str,
        stored: Option<&KVS>,
        env: &(dyn Fn(&str) -> Option<String> + Sync),
    ) -> Result<Option<Self>, BackupError> {
        let setting = |env_key: &str, key: &str| -> Option<String> {
            non_blank(env(env_key)).or_else(|| non_blank(stored.and_then(|kvs| kvs.lookup(key))))
        };
        if !parse_enable(setting(ENV_BACKUP_GDRIVE_ENABLE, ENABLE_KEY).as_deref())? {
            return Ok(None);
        }
        let credentials = if let Some(inline) = non_blank(env(ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET)) {
            inline
        } else if let Some(path) = non_blank(env(ENV_BACKUP_GDRIVE_CREDENTIALS_FILE)) {
            // The path is operator-supplied configuration; the error reports it, never the content.
            tokio::fs::read_to_string(&path)
                .await
                .map_err(|err| BackupError::Config(format!("cannot read credentials file {path}: {}", err.kind())))?
        } else if let Some(stored_secret) = non_blank(stored.and_then(|kvs| kvs.lookup(BACKUP_GDRIVE_CREDENTIALS_SECRET))) {
            stored_secret
        } else {
            return Err(BackupError::Config(format!(
                "set {BACKUP_GDRIVE_CREDENTIALS_SECRET}, {ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET} or {ENV_BACKUP_GDRIVE_CREDENTIALS_FILE}"
            )));
        };
        let number = |env_key: &str, key: &str, default: u64| -> Result<u64, BackupError> {
            match setting(env_key, key) {
                None => Ok(default),
                Some(value) => value
                    .parse::<u64>()
                    .map_err(|_| BackupError::Config(format!("{key} must be an unsigned integer"))),
            }
        };
        let buckets = setting(ENV_BACKUP_GDRIVE_BUCKETS, BACKUP_GDRIVE_BUCKETS)
            .unwrap_or_else(|| DEFAULT_BACKUP_GDRIVE_BUCKETS.to_string());
        let config = Self {
            credentials: Secret::new(credentials),
            shared_drive_id: setting(ENV_BACKUP_GDRIVE_SHARED_DRIVE_ID, BACKUP_GDRIVE_SHARED_DRIVE_ID).unwrap_or_default(),
            root_folder_id: setting(ENV_BACKUP_GDRIVE_ROOT_FOLDER_ID, BACKUP_GDRIVE_ROOT_FOLDER_ID),
            deployment_id: deployment_id.to_string(),
            buckets: BucketSelector::parse(&buckets)?,
            reconcile_interval: Duration::from_secs(number(
                ENV_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
                BACKUP_GDRIVE_RECONCILE_INTERVAL,
                DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
            )?),
            gc_interval: Duration::from_secs(number(
                ENV_BACKUP_GDRIVE_GC_INTERVAL_SECS,
                BACKUP_GDRIVE_GC_INTERVAL,
                DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
            )?),
            delete_retention_days: number(
                ENV_BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
                BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
                DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
            )?,
            max_daily_upload_bytes: number(
                ENV_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
                BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
                DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
            )?,
            workers: usize::try_from(number(
                ENV_BACKUP_GDRIVE_WORKERS,
                BACKUP_GDRIVE_WORKERS,
                u64::try_from(DEFAULT_BACKUP_GDRIVE_WORKERS).unwrap_or(u64::MAX),
            )?)
            .map_err(|_| BackupError::Config(format!("{BACKUP_GDRIVE_WORKERS} is out of range")))?,
            qps: u32::try_from(number(ENV_BACKUP_GDRIVE_QPS, BACKUP_GDRIVE_QPS, u64::from(DEFAULT_BACKUP_GDRIVE_QPS))?)
                .map_err(|_| BackupError::Config(format!("{BACKUP_GDRIVE_QPS} is out of range")))?,
        };
        config.validate()?;
        Ok(Some(config))
    }

    pub fn validate(&self) -> Result<(), BackupError> {
        let invalid = |message: String| Err(BackupError::Config(message));
        if self.credentials.expose().trim().is_empty() {
            return invalid("service account credentials are empty".to_string());
        }
        if self.shared_drive_id.is_empty() {
            return invalid(format!("{BACKUP_GDRIVE_SHARED_DRIVE_ID} is required"));
        }
        if self.deployment_id.is_empty() {
            return invalid("deployment id is not available".to_string());
        }
        if self.reconcile_interval < MIN_RECONCILE_INTERVAL {
            return invalid(format!(
                "{BACKUP_GDRIVE_RECONCILE_INTERVAL} must be at least {} seconds",
                MIN_RECONCILE_INTERVAL.as_secs()
            ));
        }
        if self.gc_interval < MIN_GC_INTERVAL {
            return invalid(format!(
                "{BACKUP_GDRIVE_GC_INTERVAL} must be at least {} seconds",
                MIN_GC_INTERVAL.as_secs()
            ));
        }
        if self.max_daily_upload_bytes == 0 {
            return invalid(format!("{BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES} must be positive"));
        }
        if self.workers == 0 || self.workers > MAX_WORKERS {
            return invalid(format!("{BACKUP_GDRIVE_WORKERS} must be between 1 and {MAX_WORKERS}"));
        }
        if self.qps == 0 || self.qps > MAX_QPS {
            return invalid(format!("{BACKUP_GDRIVE_QPS} must be between 1 and {MAX_QPS}"));
        }
        Ok(())
    }
}

fn non_blank(value: Option<String>) -> Option<String> {
    value.map(|value| value.trim().to_string()).filter(|value| !value.is_empty())
}

/// An unset value means disabled; a value that is neither on nor off is a mistake worth reporting.
fn parse_enable(value: Option<&str>) -> Result<bool, BackupError> {
    let Some(value) = value else {
        return Ok(false);
    };
    match EnableState::from_str(value) {
        Ok(state) if state.is_enabled() => Ok(true),
        Ok(state) if state.is_disabled() => Ok(false),
        _ => Err(BackupError::Config(format!("{ENABLE_KEY} must be on or off"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> BackupConfig {
        BackupConfig {
            credentials: Secret::new("{\"type\":\"service_account\"}".to_string()),
            shared_drive_id: "0Adrive".to_string(),
            root_folder_id: None,
            deployment_id: "dep-1".to_string(),
            buckets: BucketSelector::All,
            reconcile_interval: Duration::from_secs(3600),
            gc_interval: Duration::from_secs(7 * 24 * 3600),
            delete_retention_days: 30,
            max_daily_upload_bytes: 1,
            workers: 4,
            qps: 10,
        }
    }

    fn stored(pairs: &[(&str, &str)]) -> KVS {
        let mut kvs = KVS::new();
        for (key, value) in pairs {
            kvs.insert((*key).to_string(), (*value).to_string());
        }
        kvs
    }

    fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + Sync + 'a {
        move |key| {
            pairs
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_string())
        }
    }

    const SECRET_JSON: &str = r#"{"private_key":"pk"}"#;

    #[tokio::test]
    async fn disabled_unless_enabled_in_config_or_env() {
        let none = BackupConfig::resolve_with("dep", None, &env_of(&[])).await.expect("resolve");
        assert!(none.is_none());
        let off = stored(&[("enable", "off"), ("shared_drive_id", "0Adrive")]);
        assert!(
            BackupConfig::resolve_with("dep", Some(&off), &env_of(&[]))
                .await
                .expect("resolve")
                .is_none()
        );
        // The environment wins over the stored value in both directions.
        let on = stored(&[("enable", "on")]);
        let env = [("RUSTFS_BACKUP_GDRIVE_ENABLE", "off")];
        assert!(
            BackupConfig::resolve_with("dep", Some(&on), &env_of(&env))
                .await
                .expect("resolve")
                .is_none()
        );
    }

    #[tokio::test]
    async fn stored_settings_apply_and_the_environment_overrides_them() {
        let kvs = stored(&[
            ("enable", "on"),
            ("credentials_secret", SECRET_JSON),
            ("shared_drive_id", "0Adrive"),
            ("root_folder_id", "rootfolder"),
            ("buckets", "photos, docs"),
            ("reconcile_interval", "7200"),
            ("gc_interval", "86400"),
            ("workers", "8"),
        ]);
        let env = [
            ("RUSTFS_BACKUP_GDRIVE_WORKERS", "2"),
            ("RUSTFS_BACKUP_GDRIVE_SHARED_DRIVE_ID", "0Aenv"),
        ];

        let config = BackupConfig::resolve_with("dep-9", Some(&kvs), &env_of(&env))
            .await
            .expect("resolve")
            .expect("enabled");

        assert_eq!(config.credentials.expose(), SECRET_JSON);
        assert_eq!(config.shared_drive_id, "0Aenv", "env beats stored");
        assert_eq!(config.workers, 2, "env beats stored");
        assert_eq!(config.root_folder_id.as_deref(), Some("rootfolder"));
        assert_eq!(config.reconcile_interval, Duration::from_secs(7200));
        assert_eq!(config.gc_interval, Duration::from_secs(86_400));
        assert_eq!(config.deployment_id, "dep-9");
        assert!(config.buckets.includes("docs") && !config.buckets.includes("other"));
        assert_eq!(config.qps, rustfs_config::DEFAULT_BACKUP_GDRIVE_QPS, "unset keys use the default");
        let defaulted = BackupConfig::resolve_with(
            "dep",
            Some(&stored(&[
                ("enable", "on"),
                ("credentials_secret", SECRET_JSON),
                ("shared_drive_id", "d"),
            ])),
            &env_of(&[]),
        )
        .await
        .expect("resolve")
        .expect("enabled");
        assert_eq!(
            defaulted.gc_interval,
            Duration::from_secs(rustfs_config::DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS)
        );
        assert_eq!(config.delete_retention_days, rustfs_config::DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS);
    }

    #[tokio::test]
    async fn credentials_come_from_env_then_file_then_the_stored_secret() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("sa.json");
        std::fs::write(&path, "from-file").expect("write credentials file");
        let path = path.to_str().expect("utf-8 path").to_string();
        let kvs = stored(&[
            ("enable", "on"),
            ("credentials_secret", "from-store"),
            ("shared_drive_id", "d"),
        ]);

        let all = [
            ("RUSTFS_BACKUP_GDRIVE_CREDENTIALS_SECRET", "from-env"),
            ("RUSTFS_BACKUP_GDRIVE_CREDENTIALS_FILE", path.as_str()),
        ];
        let file_only = [("RUSTFS_BACKUP_GDRIVE_CREDENTIALS_FILE", path.as_str())];
        let credentials = |env: &[(&str, &str)]| {
            let kvs = kvs.clone();
            let env: Vec<(String, String)> = env.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
            async move {
                let lookup = move |key: &str| env.iter().find(|(name, _)| name == key).map(|(_, value)| value.clone());
                BackupConfig::resolve_with("dep", Some(&kvs), &lookup)
                    .await
                    .expect("resolve")
                    .expect("enabled")
                    .credentials
                    .expose()
                    .to_string()
            }
        };
        assert_eq!(credentials(&all).await, "from-env");
        assert_eq!(credentials(&file_only).await, "from-file");
        assert_eq!(credentials(&[]).await, "from-store");
    }

    #[tokio::test]
    async fn unusable_settings_are_reported_without_echoing_secrets() {
        let base = [
            ("enable", "on"),
            ("credentials_secret", SECRET_JSON),
            ("shared_drive_id", "d"),
        ];
        let with = |extra: &[(&str, &str)]| {
            let mut pairs = base.to_vec();
            pairs.extend_from_slice(extra);
            stored(&pairs)
        };
        for (kvs, why) in [
            (with(&[("workers", "many")]), "a non-numeric number"),
            (with(&[("workers", "0")]), "zero workers"),
            (with(&[("gc_interval", "60")]), "a sweep interval below the minimum"),
            (with(&[("enable", "maybe")]), "an unknown enable value"),
            (with(&[("buckets", "a,*")]), "a bucket list that mixes the wildcard"),
            (stored(&[("enable", "on"), ("shared_drive_id", "d")]), "no credentials anywhere"),
            (stored(&[("enable", "on"), ("credentials_secret", SECRET_JSON)]), "no shared drive"),
        ] {
            let err = BackupConfig::resolve_with("dep", Some(&kvs), &env_of(&[]))
                .await
                .expect_err(why);
            assert!(matches!(err, BackupError::Config(_)), "{why}: {err:?}");
            assert!(!err.to_string().contains("private_key"), "{why}: the secret leaked into {err}");
        }
    }

    #[test]
    fn bucket_selector_parses_star_and_lists() {
        assert_eq!(BucketSelector::parse(" * ").expect("star"), BucketSelector::All);
        let only = BucketSelector::parse("a, b ,,c").expect("list");
        assert!(only.includes("a") && only.includes("b") && only.includes("c"));
        assert!(!only.includes("d"));
        assert!(BucketSelector::All.includes("anything"));
        for bad in ["", " , ", "a,*"] {
            assert!(BucketSelector::parse(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn debug_output_redacts_the_credentials() {
        let rendered = format!("{:?}", valid());
        assert!(!rendered.contains("service_account"), "credentials leaked: {rendered}");
        assert!(rendered.contains("redacted"));
    }

    #[test]
    fn validation_rejects_each_unusable_setting() {
        valid().validate().expect("baseline is valid");
        let cases: [fn(&mut BackupConfig); 8] = [
            |c| c.credentials = Secret::new("  ".into()),
            |c| c.shared_drive_id.clear(),
            |c| c.deployment_id.clear(),
            |c| c.reconcile_interval = Duration::from_secs(1),
            |c| c.gc_interval = Duration::from_secs(60),
            |c| c.max_daily_upload_bytes = 0,
            |c| c.workers = 0,
            |c| c.qps = 0,
        ];
        for mutate in cases {
            let mut config = valid();
            mutate(&mut config);
            assert!(config.validate().is_err());
        }
        let mut too_many = valid();
        too_many.workers = MAX_WORKERS + 1;
        assert!(too_many.validate().is_err());
    }

    #[test]
    fn base_folder_prefers_the_root_folder() {
        let mut config = valid();
        assert_eq!(config.base_folder_id(), "0Adrive");
        config.root_folder_id = Some("folder".into());
        assert_eq!(config.base_folder_id(), "folder");
    }
}
