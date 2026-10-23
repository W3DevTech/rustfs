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

//! Google Drive backup for RustFS.
//!
//! A leader-elected reconcile pass walks the configured buckets and uploads every object version
//! whose backup status record (kept in the version's own metadata, see [`status`]) is missing or
//! stale. The status record is the durable journal, so a crash can never lose "what still needs
//! backing up". ECStore is reached only through the facade in `storage_api.rs`.

pub mod budget;
pub mod config;
pub mod error;
pub mod fast_path;
pub mod gc;
pub mod hint;
pub mod inventory;
pub mod layout;
pub mod reconciler;
pub mod report;
pub mod restore;
pub mod service;
pub mod stats;
pub mod status;
pub mod storage;
pub mod storage_api;
pub mod view;
pub mod worker;

#[cfg(test)]
mod fake_store;
#[cfg(test)]
mod tests;

pub use config::{BackupConfig, BucketSelector};
pub use error::{BackupError, StoreError};
pub use gc::GcReport;
pub use hint::{Hint, HintSender, notify_object_changed};
pub use inventory::{BackupState, Classification, InventoryEntry, InventoryError, InventoryPage, ObjectLocation};
pub use reconciler::{CycleEnd, CycleReport};
pub use report::ServiceReport;
pub use restore::{RestoreCancel, RestoreError, RestoreRequest, RestoreState, RestoreStatus};
pub use service::{BackupService, EcBackupService, install_service, installed_service};
pub use stats::StatsSnapshot;
pub use storage::{RestoreReader, RestoreWrite, RestoreWriter};
pub use storage_api::EcStoreBackend;
pub use view::{ConfigView, SettingsSource, effective_config_view, install_config_view};

pub(crate) const LOG_COMPONENT_BACKUP: &str = "backup";
pub(crate) const LOG_SUBSYSTEM_GDRIVE: &str = "gdrive";
pub(crate) const EVENT_BACKUP_CYCLE_FINISHED: &str = "backup_cycle_finished";
pub(crate) const EVENT_BACKUP_CYCLE_FAILED: &str = "backup_cycle_failed";
pub(crate) const EVENT_BACKUP_BUCKET_FAILED: &str = "backup_bucket_failed";
pub(crate) const EVENT_BACKUP_OBJECT_FAILED: &str = "backup_object_failed";
pub(crate) const EVENT_BACKUP_CURSOR_UNUSABLE: &str = "backup_cursor_unusable";
pub(crate) const EVENT_BACKUP_HINT_FAILED: &str = "backup_hint_failed";
pub(crate) const EVENT_BACKUP_GC_FINISHED: &str = "backup_gc_finished";
pub(crate) const EVENT_BACKUP_GC_FAILED: &str = "backup_gc_failed";
pub(crate) const EVENT_BACKUP_GC_FILE_FAILED: &str = "backup_gc_file_failed";
pub(crate) const EVENT_BACKUP_DROPPED_COPY: &str = "backup_dropped_copy";
pub(crate) const EVENT_BACKUP_RESTORE_FINISHED: &str = "backup_restore_finished";
pub(crate) const EVENT_BACKUP_RESTORE_FAILED: &str = "backup_restore_failed";
pub(crate) const EVENT_BACKUP_RESTORE_OBJECT_FAILED: &str = "backup_restore_object_failed";
