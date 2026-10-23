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

//! Defaults of the `backup_gdrive` admin config subsystem. The backup service reads the stored values
//! at startup; `RUSTFS_BACKUP_GDRIVE_*` environment variables override them.

use rustfs_config::server_config::{KV, KVS};
use rustfs_config::{
    BACKUP_GDRIVE_BUCKETS, BACKUP_GDRIVE_CREDENTIALS_SECRET, BACKUP_GDRIVE_DELETE_RETENTION_DAYS, BACKUP_GDRIVE_GC_INTERVAL,
    BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, BACKUP_GDRIVE_QPS, BACKUP_GDRIVE_RECONCILE_INTERVAL, BACKUP_GDRIVE_ROOT_FOLDER_ID,
    BACKUP_GDRIVE_SHARED_DRIVE_ID, BACKUP_GDRIVE_WORKERS, DEFAULT_BACKUP_GDRIVE_BUCKETS,
    DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS, DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS,
    DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES, DEFAULT_BACKUP_GDRIVE_QPS, DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS,
    DEFAULT_BACKUP_GDRIVE_WORKERS, ENABLE_KEY, EnableState,
};
use std::sync::LazyLock;

fn kv(key: &str, value: String, hidden_if_empty: bool) -> KV {
    KV {
        key: key.to_owned(),
        value,
        hidden_if_empty,
    }
}

pub static DEFAULT_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        // The service-account key is hidden while empty and redacted by name once set.
        kv(BACKUP_GDRIVE_CREDENTIALS_SECRET, String::new(), true),
        kv(BACKUP_GDRIVE_SHARED_DRIVE_ID, String::new(), false),
        kv(BACKUP_GDRIVE_ROOT_FOLDER_ID, String::new(), false),
        kv(BACKUP_GDRIVE_BUCKETS, DEFAULT_BACKUP_GDRIVE_BUCKETS.to_owned(), false),
        kv(
            BACKUP_GDRIVE_RECONCILE_INTERVAL,
            DEFAULT_BACKUP_GDRIVE_RECONCILE_INTERVAL_SECS.to_string(),
            false,
        ),
        kv(BACKUP_GDRIVE_GC_INTERVAL, DEFAULT_BACKUP_GDRIVE_GC_INTERVAL_SECS.to_string(), false),
        kv(
            BACKUP_GDRIVE_DELETE_RETENTION_DAYS,
            DEFAULT_BACKUP_GDRIVE_DELETE_RETENTION_DAYS.to_string(),
            false,
        ),
        kv(
            BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES,
            DEFAULT_BACKUP_GDRIVE_MAX_DAILY_UPLOAD_BYTES.to_string(),
            false,
        ),
        kv(BACKUP_GDRIVE_WORKERS, DEFAULT_BACKUP_GDRIVE_WORKERS.to_string(), false),
        kv(BACKUP_GDRIVE_QPS, DEFAULT_BACKUP_GDRIVE_QPS.to_string(), false),
    ])
});

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_config::BACKUP_GDRIVE_KEYS;

    #[test]
    fn defaults_cover_exactly_the_declared_keys() {
        let mut declared: Vec<&str> = BACKUP_GDRIVE_KEYS.to_vec();
        let mut defaulted: Vec<&str> = DEFAULT_KVS.0.iter().map(|kv| kv.key.as_str()).collect();
        declared.sort_unstable();
        defaulted.sort_unstable();
        assert_eq!(declared, defaulted);
    }

    #[test]
    fn defaults_leave_backup_off_and_unconfigured() {
        assert_eq!(DEFAULT_KVS.get(ENABLE_KEY), "off");
        assert_eq!(DEFAULT_KVS.get(BACKUP_GDRIVE_CREDENTIALS_SECRET), "");
        assert_eq!(DEFAULT_KVS.get(BACKUP_GDRIVE_SHARED_DRIVE_ID), "");
        assert_eq!(DEFAULT_KVS.get(BACKUP_GDRIVE_BUCKETS), "*");
        assert_eq!(DEFAULT_KVS.get(BACKUP_GDRIVE_WORKERS), "4");
    }
}
