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

//! Typed failures of the backup service.

use rustfs_gdrive_client::DriveError;

/// Failure reported by the object-store side of the backup service.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The bucket, object, version, or config entry does not exist (or is a delete marker).
    #[error("object not found")]
    NotFound,
    /// The object was overwritten after it was read, so a write derived from that read was refused.
    #[error("object changed since it was read")]
    Changed,
    /// Any other storage failure; the message never carries object content or credentials.
    #[error("object store operation failed: {0}")]
    Failed(String),
}

/// Failure of a backup operation.
#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("backup configuration is invalid: {0}")]
    Config(String),
    #[error("google drive call failed: {0}")]
    Drive(#[from] DriveError),
    #[error("object store call failed: {0}")]
    Store(#[from] StoreError),
    /// A recorded backup status could not be decoded or encoded.
    #[error("backup status record is invalid: {0}")]
    Status(String),
    /// The object's metadata does not fit in Drive file properties; no sidecar file is written.
    #[error("object metadata does not fit in drive file properties: {0}")]
    MetadataTooLarge(String),
    /// The object's plaintext size cannot be determined, so a sized upload is impossible.
    #[error("object size is not known")]
    SizeUnknown,
    #[error("backup i/o failed")]
    Io(#[from] std::io::Error),
}

impl BackupError {
    /// Failures that every further object would hit too, so the cycle stops instead of retrying each one.
    pub fn is_systemic(&self) -> bool {
        matches!(
            self,
            Self::Drive(DriveError::Auth(_) | DriveError::StorageQuota | DriveError::ItemLimit | DriveError::DailyUploadLimit)
        )
    }

    /// Stable low-cardinality label for logs and metrics.
    pub fn class(&self) -> &'static str {
        match self {
            Self::Config(_) => "config",
            Self::Drive(err) => err.class(),
            Self::Store(StoreError::NotFound) => "not_found",
            Self::Store(StoreError::Changed) => "changed",
            Self::Store(StoreError::Failed(_)) => "store",
            Self::Status(_) => "status",
            Self::MetadataTooLarge(_) => "metadata_too_large",
            Self::SizeUnknown => "size_unknown",
            Self::Io(_) => "io",
        }
    }
}
