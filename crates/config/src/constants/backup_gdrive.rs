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

//! Environment settings for the Google Drive backup service.

/// Enables the Google Drive backup service. Default: `false`.
pub const ENV_BACKUP_GDRIVE_ENABLE: &str = "RUSTFS_BACKUP_GDRIVE_ENABLE";
/// Service-account JSON key, inline. A secret: never log it.
pub const ENV_BACKUP_GDRIVE_CREDENTIALS_SECRET: &str = "RUSTFS_BACKUP_GDRIVE_CREDENTIALS_SECRET";
/// Path of a file holding the service-account JSON key; used when the inline value is unset.
pub const ENV_BACKUP_GDRIVE_CREDENTIALS_FILE: &str = "RUSTFS_BACKUP_GDRIVE_CREDENTIALS_FILE";
/// Shared Drive that receives the backup.
pub const ENV_BACKUP_GDRIVE_SHARED_DRIVE_ID: &str = "RUSTFS_BACKUP_GDRIVE_SHARED_DRIVE_ID";
/// Optional folder inside the Shared Drive; defaults to the Shared Drive root.
pub const ENV_BACKUP_GDRIVE_ROOT_FOLDER_ID: &str = "RUSTFS_BACKUP_GDRIVE_ROOT_FOLDER_ID";
/// Buckets to back up: `*` or a comma-separated list. Default: `*`.
pub const ENV_BACKUP_GDRIVE_BUCKETS: &str = "RUSTFS_BACKUP_GDRIVE_BUCKETS";
/// Seconds between reconcile passes. Default: 21600 (6 hours).
pub const ENV_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS: &str = "RUSTFS_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS";
/// Seconds between delete-GC sweeps. Default: 604800 (7 days).
pub const ENV_BACKUP_GDRIVE_GC_INTERVAL_SECS: &str = "RUSTFS_BACKUP_GDRIVE_GC_INTERVAL_SECS";
/// Days a deleted object's backup copy is retained. Default: 30.
pub const ENV_BACKUP_GDRIVE_DELETE_RETENTION_DAYS: &str = "RUSTFS_BACKUP_GDRIVE_DELETE_RETENTION_DAYS";
/// Bytes uploaded per 24 hours at most. Default: 700 GiB (below Drive's 750 GB/day cap).
pub const ENV_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES: &str = "RUSTFS_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES";
/// Concurrent uploads. Default: 4.
pub const ENV_BACKUP_GDRIVE_WORKERS: &str = "RUSTFS_BACKUP_GDRIVE_WORKERS";
/// Drive API requests per second. Default: 10.
pub const ENV_BACKUP_GDRIVE_QPS: &str = "RUSTFS_BACKUP_GDRIVE_QPS";

pub const DEFAULT_BACKUP_GDRIVE_ENABLE: bool = false;
pub const DEFAULT_BACKUP_GDRIVE_BUCKETS: &str = "*";
pub const DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS: u64 = 6 * 60 * 60;
pub const DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS: u64 = 30;
pub const DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES: u64 = 700 * 1024 * 1024 * 1024;
pub const DEFAULT_BACKUP_GDRIVE_WORKERS: usize = 4;
pub const DEFAULT_BACKUP_GDRIVE_QPS: u32 = 10;

/// Admin config subsystem name (`rc admin config set <alias> backup_gdrive ...`).
pub const BACKUP_GDRIVE_SUB_SYS: &str = "backup_gdrive";
/// Service-account JSON key. A secret: the admin config API redacts it by name.
pub const BACKUP_GDRIVE_CREDENTIALS_SECRET: &str = "credentials_secret";
pub const BACKUP_GDRIVE_SHARED_DRIVE_ID: &str = "shared_drive_id";
pub const BACKUP_GDRIVE_ROOT_FOLDER_ID: &str = "root_folder_id";
pub const BACKUP_GDRIVE_BUCKETS: &str = "buckets";
/// Seconds between reconcile passes.
pub const BACKUP_GDRIVE_RECONCILE_INTERVAL: &str = "reconcile_interval";
/// Seconds between delete-GC sweeps.
pub const BACKUP_GDRIVE_GC_INTERVAL: &str = "gc_interval";
pub const BACKUP_GDRIVE_DELETE_RETENTION_DAYS: &str = "delete_retention_days";
pub const BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES: &str = "max_daily_upload_bytes";
pub const BACKUP_GDRIVE_WORKERS: &str = "workers";
pub const BACKUP_GDRIVE_QPS: &str = "qps";

/// Keys of the `backup_gdrive` admin config subsystem.
pub const BACKUP_GDRIVE_KEYS: &[&str] = &[
    crate::ENABLE_KEY,
    BACKUP_GDRIVE_CREDENTIALS_SECRET,
    BACKUP_GDRIVE_SHARED_DRIVE_ID,
    BACKUP_GDRIVE_ROOT_FOLDER_ID,
    BACKUP_GDRIVE_BUCKETS,
    BACKUP_GDRIVE_RECONCILE_INTERVAL,
    BACKUP_GDRIVE_GC_INTERVAL,
    BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
    BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
    BACKUP_GDRIVE_WORKERS,
    BACKUP_GDRIVE_QPS,
];
