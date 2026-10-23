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

//! The object-store view the backup service needs.
//!
//! The service is generic over [`BackupStorage`] so its logic is tested against an in-memory store;
//! the ECStore implementation lives behind the facade in `storage_api.rs`.

use crate::error::StoreError;
use crate::status::StatusRead;
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::AsyncRead;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// One object version as the backup sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion {
    pub bucket: String,
    pub key: String,
    /// `None` for the unversioned (null) version.
    pub version_id: Option<String>,
    /// Identity of the stored content; a recorded backup is current only while this is unchanged.
    pub etag: String,
    /// Plaintext size in bytes; `None` when it cannot be determined.
    pub size: Option<u64>,
    pub mod_time_unix: Option<i64>,
    pub content_type: Option<String>,
    /// Client-visible metadata (`x-amz-meta-*` and the standard content headers).
    pub user_metadata: BTreeMap<String, String>,
    pub tags: String,
    pub delete_marker: bool,
    /// The data lives in an ILM tier; the tier file is then the only copy.
    pub transitioned: bool,
    /// Remote object version of the tier copy of a transitioned version. For a Drive tier this is the
    /// Drive file ID; any other tier yields an id Drive does not know.
    pub tier_remote_version: Option<String>,
    /// SSE-C objects cannot be read without the client key and are never backed up.
    pub ssec: bool,
    pub status: StatusRead,
}

/// An opened object body with the metadata the read observed.
pub struct ObjectBody {
    pub reader: Box<dyn AsyncRead + Unpin + Send + Sync>,
    pub version: ObjectVersion,
}

impl std::fmt::Debug for ObjectBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectBody")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// One object a restore writes back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreWrite {
    pub bucket: String,
    pub key: String,
    /// Exact length of the body.
    pub size: u64,
    pub content_type: Option<String>,
    /// Client-visible metadata as recorded by the backup (`x-amz-meta-*` and the standard content headers).
    pub user_metadata: BTreeMap<String, String>,
    pub tags: String,
    /// Lowercase hex MD5 the body must hash to; the write fails and commits nothing otherwise.
    pub expected_md5_hex: Option<String>,
}

/// Body of a restored object.
pub type RestoreReader = Box<dyn AsyncRead + Unpin + Send>;

/// Writes restored objects. The server supplies the implementation that runs the ordinary PutObject
/// policy (default encryption, quota, versioning, replication, events); this crate cannot depend on it.
#[async_trait]
pub trait RestoreWriter: Send + Sync + 'static {
    async fn put(&self, write: &RestoreWrite, reader: RestoreReader) -> Result<(), StoreError>;
}

/// Proof that this node is the backup leader. Dropping it releases the leadership.
pub trait LeaderLease: Send + Sync {
    /// The lease's refresh quorum was lost; the holder must stop mutating state.
    fn is_lost(&self) -> bool;
}

/// Receiver of a bucket walk: versions in key order, then the channel closes.
pub type WalkReceiver = mpsc::Receiver<Result<ObjectVersion, StoreError>>;

#[async_trait]
pub trait BackupStorage: Send + Sync + 'static {
    /// User buckets, excluding reserved system buckets.
    async fn list_buckets(&self) -> Result<Vec<String>, StoreError>;

    /// Latest version of every key in `bucket` after `marker`, in key order.
    async fn walk_latest(
        &self,
        bucket: &str,
        marker: Option<String>,
        cancel: CancellationToken,
    ) -> Result<WalkReceiver, StoreError>;

    /// Current metadata of one version. A delete marker or missing version is `NotFound`.
    async fn stat(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<ObjectVersion, StoreError>;

    /// Open the plaintext body of a version together with the metadata observed by the read.
    async fn open(&self, version: &ObjectVersion) -> Result<ObjectBody, StoreError>;

    /// Persist the encoded backup status record on the version's metadata.
    async fn stamp(&self, version: &ObjectVersion, status_value: &str) -> Result<(), StoreError>;

    /// Write `write.size` bytes from `reader` as a new current version of the object, the way a client
    /// PUT would (bucket defaults and quota apply). The bucket already exists.
    async fn put_restored(&self, write: &RestoreWrite, reader: RestoreReader) -> Result<(), StoreError>;

    async fn load_cursor(&self, bucket: &str) -> Result<Option<Vec<u8>>, StoreError>;
    async fn save_cursor(&self, bucket: &str, data: Vec<u8>) -> Result<(), StoreError>;
    async fn clear_cursor(&self, bucket: &str) -> Result<(), StoreError>;

    /// Take cluster-wide backup leadership; `None` when another node holds it.
    async fn acquire_leader(&self, timeout: Duration) -> Result<Option<Box<dyn LeaderLease>>, StoreError>;
}
