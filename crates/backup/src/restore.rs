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

//! Restore a bucket from the Drive copies the backup service wrote.
//!
//! A restore is a leader-only background job: it holds the cluster-wide backup lock for its whole
//! run, so no reconcile pass or delete sweep runs beside it. It reads two sources, in this order:
//!
//! 1. `rustfs-<deployment>/backup/<bucket>/`: one file per object, written by the uploader.
//! 2. `tier/**`: files the ILM transition owns, taken only when the reconciler linked them to this
//!    deployment (`rfs_dep`) and recorded the object's metadata on them. A key can have several linked
//!    tier files (one per transitioned version), so a first pass over the tier tree picks the file
//!    whose recorded modification time is newest and only that file is restored.
//!
//! Each object is written through [`BackupStorage::put_restored`], so it becomes an ordinary new
//! version. Progress is kept in the config store; a restore is idempotent while `overwrite` is false,
//! so an interrupted job is continued by starting it again.

use crate::error::{BackupError, StoreError};
use crate::layout::{
    DriveLayout, KIND_BACKUP, KIND_TIER, ObjectMeta, PROP_BUCKET, PROP_DEPLOYMENT, PROP_KIND, decode_blob, key_hash,
};
use crate::reconciler::LEADER_LOCK_TIMEOUT;
use crate::stats::now_unix;
use crate::storage::{BackupStorage, LeaderLease, RestoreWrite};
use crate::{EVENT_BACKUP_RESTORE_FAILED, EVENT_BACKUP_RESTORE_FINISHED, EVENT_BACKUP_RESTORE_OBJECT_FAILED};
use crate::{LOG_COMPONENT_BACKUP, LOG_SUBSYSTEM_GDRIVE};
use futures::StreamExt;
use futures::stream;
use rustfs_gdrive_client::{DriveClient, DriveFile};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Name under which the job record is kept next to the bucket cursors. It is not a valid bucket
/// name (buckets cannot contain an underscore), so it can never collide with a cursor.
const RESTORE_RECORD: &str = "_restore";
/// Present while an operator has asked the running restore to stop. Kept in the config store like the
/// job record, so a request reaches the job whichever node it was sent to.
const CANCEL_RECORD: &str = "_restore_cancel";
/// How often the running job looks for a stop request.
const CANCEL_POLL: Duration = Duration::from_millis(500);
/// How long a status read waits for the backup lock when it checks that a job recorded as running
/// still has an owner.
const LIVENESS_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
/// `result` of a job whose node went away before it stored an end state.
const RESULT_INTERRUPTED: &str = "interrupted";
const RECORD_PREFIX: &[u8] = b"v1\n";
/// Folder levels walked below the tier root; deeper folders are ignored.
const MAX_TIER_DEPTH: usize = 16;
const MAX_NAME_BYTES: usize = 255;
const MAX_PREFIX_BYTES: usize = 1024;
const MAX_DEPLOYMENT_ID_BYTES: usize = 128;

/// What to restore. Unknown fields are refused so a misspelled option cannot silently change meaning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    /// Bucket the objects were backed up from.
    pub bucket: String,
    /// Only keys starting with this prefix.
    #[serde(default)]
    pub prefix: Option<String>,
    /// Bucket to write into; it must exist. Defaults to `bucket`.
    #[serde(default)]
    pub target_bucket: Option<String>,
    /// Replace objects that already exist in the target. Off by default: existing keys are kept.
    #[serde(default)]
    pub overwrite: bool,
    /// Deployment whose backup is read; defaults to this deployment. Needed on a rebuilt cluster,
    /// whose deployment ID differs from the one that wrote the backup.
    #[serde(default)]
    pub source_deployment_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Resolved {
    bucket: String,
    target_bucket: String,
    prefix: String,
    overwrite: bool,
    source_deployment_id: String,
}

fn is_valid_bucket_ref(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_NAME_BYTES && !name.contains('/') && !name.chars().any(char::is_control)
}

fn is_valid_deployment_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_DEPLOYMENT_ID_BYTES
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

impl RestoreRequest {
    fn resolve(&self, own_deployment_id: &str) -> Result<Resolved, RestoreError> {
        let invalid = |what: &str| RestoreError::InvalidRequest(what.to_string());
        if !is_valid_bucket_ref(&self.bucket) {
            return Err(invalid("bucket must be a bucket name"));
        }
        let target_bucket = self.target_bucket.clone().unwrap_or_else(|| self.bucket.clone());
        if !is_valid_bucket_ref(&target_bucket) {
            return Err(invalid("target_bucket must be a bucket name"));
        }
        let prefix = self.prefix.clone().unwrap_or_default();
        if prefix.len() > MAX_PREFIX_BYTES {
            return Err(invalid("prefix is longer than an object key can be"));
        }
        let source_deployment_id = self
            .source_deployment_id
            .clone()
            .unwrap_or_else(|| own_deployment_id.to_string());
        if !is_valid_deployment_id(&source_deployment_id) {
            return Err(invalid("source_deployment_id must be 1-128 characters of A-Z, a-z, 0-9, '-', '_' or '.'"));
        }
        Ok(Resolved {
            bucket: self.bucket.clone(),
            target_bucket,
            prefix,
            overwrite: self.overwrite,
            source_deployment_id,
        })
    }
}

/// A restore request that could not be started.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error("restore request is invalid: {0}")]
    InvalidRequest(String),
    #[error("a restore is already running")]
    AlreadyRunning,
    /// Another node holds the backup lock: a reconcile pass or another restore is running.
    #[error("another node holds the backup leadership")]
    NotLeader,
    #[error("the target bucket does not exist")]
    TargetBucketMissing,
    #[error("restore could not start: {0}")]
    Backup(#[from] BackupError),
}

impl RestoreError {
    /// Stable low-cardinality label.
    pub fn class(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request",
            Self::AlreadyRunning => "already_running",
            Self::NotLeader => "not_leader",
            Self::TargetBucketMissing => "target_bucket_missing",
            Self::Backup(err) => err.class(),
        }
    }
}

/// Answer to a request to stop the running restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreCancel {
    /// The running job will stop at its next check, usually within a second or two.
    Requested,
    /// No restore is running, so there is nothing to stop.
    NotRunning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestoreState {
    /// No restore has run.
    Idle,
    Running,
    Completed,
    Failed,
    Cancelled,
}

/// Progress and outcome of the latest restore. Counts and labels only: never keys, file IDs or
/// credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreStatus {
    pub state: RestoreState,
    pub bucket: String,
    pub target_bucket: String,
    pub prefix: String,
    pub overwrite: bool,
    pub source_deployment_id: String,
    pub started_unix: u64,
    pub finished_unix: Option<u64>,
    /// Backup and tier files that belong to the request.
    pub scanned: u64,
    pub restored: u64,
    pub bytes_restored: u64,
    /// Keys already in the target (with `overwrite` off).
    pub skipped_existing: u64,
    /// A second file for a key this restore already handled.
    pub skipped_duplicate: u64,
    /// Tier files whose stored bytes are not the object's plaintext (encrypted or compressed), which
    /// only a transitioned stub can serve.
    pub skipped_opaque: u64,
    pub failed: u64,
    /// Failures by stable class label.
    pub failures: BTreeMap<String, u64>,
    /// How the job ended: `completed`, `cancelled`, `lease_lost`, `interrupted` (its node went away
    /// first), or a failure class.
    pub result: Option<String>,
}

impl RestoreStatus {
    pub fn idle() -> Self {
        Self {
            state: RestoreState::Idle,
            bucket: String::new(),
            target_bucket: String::new(),
            prefix: String::new(),
            overwrite: false,
            source_deployment_id: String::new(),
            started_unix: 0,
            finished_unix: None,
            scanned: 0,
            restored: 0,
            bytes_restored: 0,
            skipped_existing: 0,
            skipped_duplicate: 0,
            skipped_opaque: 0,
            failed: 0,
            failures: BTreeMap::new(),
            result: None,
        }
    }

    fn started(request: &Resolved) -> Self {
        Self {
            state: RestoreState::Running,
            bucket: request.bucket.clone(),
            target_bucket: request.target_bucket.clone(),
            prefix: request.prefix.clone(),
            overwrite: request.overwrite,
            source_deployment_id: request.source_deployment_id.clone(),
            started_unix: now_unix(),
            ..Self::idle()
        }
    }

    fn record_failure(&mut self, class: &str) {
        self.failed += 1;
        *self.failures.entry(class.to_string()).or_default() += 1;
    }

    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        let mut record = RECORD_PREFIX.to_vec();
        serde_json::to_writer(&mut record, self).ok()?;
        Some(record)
    }

    fn decode(data: &[u8]) -> Option<Self> {
        serde_json::from_slice(data.strip_prefix(RECORD_PREFIX)?).ok()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Backup,
    Tier,
}

enum Outcome {
    Restored {
        bytes: u64,
    },
    Existing,
    Duplicate,
    Opaque,
    /// The file belongs to another bucket or prefix.
    OutOfScope,
}

/// Which of the two walks of the tier tree is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pass {
    /// Only record, per key, the tier file that holds its newest recorded version.
    Index,
    Restore,
}

/// Ordering of the tier files that name one key: newest recorded modification time first, then the
/// Drive creation time and file ID so that equal times still resolve the same way on every run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TierRank {
    mod_time_unix: Option<i64>,
    created_time: String,
    file_id: String,
}

enum End {
    Completed,
    Cancelled,
    LeaseLost,
}

struct Job<'a> {
    request: &'a Resolved,
    lease: &'a dyn LeaderLease,
    cancel: &'a CancellationToken,
    /// Hashes of the keys this job already handled, so a key is written once even when a backup file
    /// and a stale tier file both name it.
    claimed: Mutex<HashSet<String>>,
    /// Per key hash, the newest tier file of the key; filled by the [`Pass::Index`] walk. Holds one
    /// small entry per tier-linked key in scope.
    tier_newest: Mutex<HashMap<String, TierRank>>,
}

impl Job<'_> {
    fn stop_reason(&self) -> Option<End> {
        if self.cancel.is_cancelled() {
            Some(End::Cancelled)
        } else if self.lease.is_lost() {
            Some(End::LeaseLost)
        } else {
            None
        }
    }

    /// Remember `rank` when it is the newest tier file seen for `key`.
    fn index_tier_file(&self, key: &str, rank: TierRank) {
        let mut newest = self.tier_newest.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match newest.entry(key_hash(key)) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                if rank > *entry.get() {
                    entry.insert(rank);
                }
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(rank);
            }
        }
    }

    /// Whether `file_id` is the newest tier file indexed for `key`.
    fn is_newest_tier_file(&self, key: &str, file_id: &str) -> bool {
        self.tier_newest
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key_hash(key))
            .is_some_and(|rank| rank.file_id == file_id)
    }

    fn claim(&self, key: &str) -> bool {
        self.claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key_hash(key))
    }
}

pub struct Restorer<S: BackupStorage> {
    storage: Arc<S>,
    drive: DriveClient,
    base_id: String,
    own_deployment_id: String,
    workers: usize,
    status: Mutex<RestoreStatus>,
}

impl<S: BackupStorage> Restorer<S> {
    pub fn new(storage: Arc<S>, drive: DriveClient, base_id: String, own_deployment_id: String, workers: usize) -> Self {
        Self {
            storage,
            drive,
            base_id,
            own_deployment_id,
            workers: workers.max(1),
            status: Mutex::new(RestoreStatus::idle()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RestoreStatus> {
        self.status.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn update(&self, change: impl FnOnce(&mut RestoreStatus)) {
        change(&mut self.lock());
    }

    /// Latest status: the running job's, else the newest record in the config store (a restore that
    /// ran on another node or before a restart), else idle.
    pub async fn status(&self) -> RestoreStatus {
        let local = self.lock().clone();
        if local.state == RestoreState::Running {
            return local;
        }
        match self.storage.load_cursor(RESTORE_RECORD).await {
            Ok(Some(data)) => match RestoreStatus::decode(&data) {
                Some(stored) if stored.started_unix >= local.started_unix => self.without_dead_owner(stored).await,
                _ => local,
            },
            _ => local,
        }
    }

    /// A job holds the backup lock until its end state is stored, so a record that still says
    /// `running` while the lock is free belongs to a node that died mid-job.
    async fn without_dead_owner(&self, mut stored: RestoreStatus) -> RestoreStatus {
        if stored.state != RestoreState::Running {
            return stored;
        }
        if let Ok(Some(lease)) = self.storage.acquire_leader(LIVENESS_PROBE_TIMEOUT).await {
            drop(lease);
            stored.state = RestoreState::Failed;
            stored.result = Some(RESULT_INTERRUPTED.to_string());
        }
        stored
    }

    /// Ask the running restore, on whichever node, to stop. Objects already written stay; starting the
    /// restore again continues it.
    pub async fn cancel(&self) -> Result<RestoreCancel, BackupError> {
        if self.status().await.state != RestoreState::Running {
            return Ok(RestoreCancel::NotRunning);
        }
        self.storage
            .save_cursor(CANCEL_RECORD, RECORD_PREFIX.to_vec())
            .await
            .map_err(BackupError::from)?;
        Ok(RestoreCancel::Requested)
    }

    async fn persist(&self) {
        let Some(record) = self.lock().encode() else {
            return;
        };
        // A lost progress record only affects the status view, never the restore.
        let _ = self.storage.save_cursor(RESTORE_RECORD, record).await;
    }

    /// Validate `request`, take the backup leadership and run the restore in the background.
    /// Returns the initial status; poll [`Self::status`] for progress.
    pub async fn start(
        self: &Arc<Self>,
        request: &RestoreRequest,
        cancel: CancellationToken,
    ) -> Result<RestoreStatus, RestoreError> {
        let resolved = request.resolve(&self.own_deployment_id)?;
        let previous = {
            let mut status = self.lock();
            if status.state == RestoreState::Running {
                return Err(RestoreError::AlreadyRunning);
            }
            std::mem::replace(&mut *status, RestoreStatus::started(&resolved))
        };
        let lease = match self.take_lease(&resolved).await {
            Ok(lease) => lease,
            Err(err) => {
                *self.lock() = previous;
                return Err(err);
            }
        };
        self.persist().await;
        let initial = self.lock().clone();
        let job = self.clone();
        tokio::spawn(async move { job.run(resolved, lease, cancel).await });
        Ok(initial)
    }

    async fn take_lease(&self, request: &Resolved) -> Result<Box<dyn LeaderLease>, RestoreError> {
        let lease = self
            .storage
            .acquire_leader(LEADER_LOCK_TIMEOUT)
            .await
            .map_err(BackupError::from)?
            .ok_or(RestoreError::NotLeader)?;
        let buckets = self.storage.list_buckets().await.map_err(BackupError::from)?;
        if !buckets.contains(&request.target_bucket) {
            return Err(RestoreError::TargetBucketMissing);
        }
        // A stop request for an earlier job must not end this one.
        self.storage.clear_cursor(CANCEL_RECORD).await.map_err(BackupError::from)?;
        Ok(lease)
    }

    async fn run(&self, request: Resolved, lease: Box<dyn LeaderLease>, cancel: CancellationToken) {
        let job = Job {
            request: &request,
            lease: lease.as_ref(),
            cancel: &cancel,
            claimed: Mutex::new(HashSet::new()),
            tier_newest: Mutex::new(HashMap::new()),
        };
        let watcher = tokio::spawn(watch_stop_requests(self.storage.clone(), cancel.clone()));
        let outcome = self.execute(&job).await;
        watcher.abort();
        // A request that arrived after the last check has nothing left to stop.
        let _ = self.storage.clear_cursor(CANCEL_RECORD).await;
        let (state, result) = match &outcome {
            Ok(End::Completed) => (RestoreState::Completed, "completed"),
            Ok(End::Cancelled) => (RestoreState::Cancelled, "cancelled"),
            Ok(End::LeaseLost) => (RestoreState::Failed, "lease_lost"),
            Err(err) => (RestoreState::Failed, err.class()),
        };
        self.update(|status| {
            status.state = state;
            status.finished_unix = Some(now_unix());
            status.result = Some(result.to_string());
        });
        self.persist().await;
        let status = self.lock().clone();
        if state == RestoreState::Failed {
            warn!(
                event = EVENT_BACKUP_RESTORE_FAILED,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                result,
                scanned = status.scanned,
                restored = status.restored,
                failed = status.failed,
                "Backup restore stopped"
            );
        } else {
            info!(
                event = EVENT_BACKUP_RESTORE_FINISHED,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                result,
                scanned = status.scanned,
                restored = status.restored,
                bytes_restored = status.bytes_restored,
                skipped_existing = status.skipped_existing,
                skipped_opaque = status.skipped_opaque,
                failed = status.failed,
                "Backup restore finished"
            );
        }
        // The lease is held until the final status is stored.
        drop(lease);
    }

    async fn execute(&self, job: &Job<'_>) -> Result<End, BackupError> {
        let layout = DriveLayout::new(self.base_id.clone(), job.request.source_deployment_id.clone());
        if let Some(folder) = layout.find_bucket_folder(&self.drive, &job.request.bucket).await?
            && let Some(end) = self.scan(job, folder, Source::Backup, Pass::Restore).await?
        {
            return Ok(end);
        }
        if let Some(root) = layout.find_tier_root(&self.drive).await? {
            // Drive lists files in no useful order, so which of a key's tier files is the current
            // one is decided before any of them is written.
            if let Some(end) = self.scan(job, root.clone(), Source::Tier, Pass::Index).await? {
                return Ok(end);
            }
            if let Some(end) = self.scan(job, root, Source::Tier, Pass::Restore).await? {
                return Ok(end);
            }
        }
        Ok(End::Completed)
    }

    /// Walk the candidate files below `root`: restore them, or only index them for `pass`
    /// [`Pass::Index`]. `Some` ends the job early.
    async fn scan(&self, job: &Job<'_>, root: String, source: Source, pass: Pass) -> Result<Option<End>, BackupError> {
        // An explicit stack with a depth cap: the tier tree is user-shaped and must not overflow the stack.
        let mut folders = vec![(root, 0usize)];
        while let Some((folder, depth)) = folders.pop() {
            let mut page_token: Option<String> = None;
            loop {
                if let Some(end) = job.stop_reason() {
                    return Ok(Some(end));
                }
                let page = self.drive.list_children(&folder, page_token.as_deref()).await?;
                let mut candidates = Vec::new();
                for file in page.files {
                    if file.is_folder() {
                        if source == Source::Tier && depth < MAX_TIER_DEPTH {
                            folders.push((file.id, depth + 1));
                        }
                    } else if is_candidate(&file, source, job.request) {
                        candidates.push(file);
                    }
                }
                if pass == Pass::Index {
                    for file in &candidates {
                        Self::index_tier_candidate(job, file);
                    }
                    match page.next_page_token.filter(|token| !token.is_empty()) {
                        Some(token) => page_token = Some(token),
                        None => break,
                    }
                    continue;
                }
                let mut results = stream::iter(candidates)
                    .map(|file| self.restore_file(job, source, file))
                    .buffer_unordered(self.workers);
                while let Some(result) = results.next().await {
                    match result {
                        Ok(outcome) => self.record(&outcome),
                        Err(err) => {
                            self.update(|status| status.record_failure(err.class()));
                            if err.is_systemic() {
                                return Err(err);
                            }
                            warn!(
                                event = EVENT_BACKUP_RESTORE_OBJECT_FAILED,
                                component = LOG_COMPONENT_BACKUP,
                                subsystem = LOG_SUBSYSTEM_GDRIVE,
                                class = err.class(),
                                "Backup restore could not restore an object"
                            );
                        }
                    }
                    if let Some(end) = job.stop_reason() {
                        return Ok(Some(end));
                    }
                }
                drop(results);
                self.persist().await;
                match page.next_page_token.filter(|token| !token.is_empty()) {
                    Some(token) => page_token = Some(token),
                    None => break,
                }
            }
        }
        Ok(None)
    }

    /// A file whose metadata cannot be read is left out; the restore pass reports it as a failure.
    fn index_tier_candidate(job: &Job<'_>, file: &DriveFile) {
        let Ok(meta) = decode_blob(&file.properties) else {
            return;
        };
        if !in_scope(&meta, job.request) {
            return;
        }
        job.index_tier_file(
            &meta.key,
            TierRank {
                mod_time_unix: meta.mod_time_unix,
                created_time: file.created_time.clone().unwrap_or_default(),
                file_id: file.id.clone(),
            },
        );
    }

    fn record(&self, outcome: &Outcome) {
        self.update(|status| match outcome {
            Outcome::Restored { bytes } => {
                status.restored += 1;
                status.bytes_restored = status.bytes_restored.saturating_add(*bytes);
            }
            Outcome::Existing => status.skipped_existing += 1,
            Outcome::Duplicate => status.skipped_duplicate += 1,
            Outcome::Opaque => status.skipped_opaque += 1,
            Outcome::OutOfScope => {}
        });
    }

    async fn restore_file(&self, job: &Job<'_>, source: Source, file: DriveFile) -> Result<Outcome, BackupError> {
        let request = job.request;
        // The metadata blob is the authority on what the file is; the listing properties only narrowed the search.
        let meta = decode_blob(&file.properties)?;
        if !in_scope(&meta, request) {
            return Ok(Outcome::OutOfScope);
        }
        self.update(|status| status.scanned += 1);
        // An older tier file of a key whose newer version is also tiered would put a stale version back.
        if source == Source::Tier && !job.is_newest_tier_file(&meta.key, &file.id) {
            return Ok(Outcome::Duplicate);
        }
        if !job.claim(&meta.key) {
            return Ok(Outcome::Duplicate);
        }
        if !request.overwrite {
            match self.storage.stat(&request.target_bucket, &meta.key, None).await {
                Ok(_) => return Ok(Outcome::Existing),
                Err(StoreError::NotFound) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let size = file.size.ok_or(BackupError::SizeUnknown)?;
        match (source, meta.size) {
            (Source::Backup, Some(plain)) if plain != size => {
                return Err(BackupError::Status(
                    "the Drive file size differs from the recorded object size".to_string(),
                ));
            }
            // A tier file holds the object's stored bytes; they are its content only when nothing
            // (encryption, compression) changed their length.
            (Source::Tier, recorded) if recorded != Some(size) => return Ok(Outcome::Opaque),
            _ => {}
        }
        let reader = self.drive.download(&file.id, None).await?;
        if reader.content_length().is_some_and(|promised| promised != size) {
            return Err(BackupError::Status("the Drive download length differs from the file size".to_string()));
        }
        let write = RestoreWrite {
            bucket: request.target_bucket.clone(),
            key: meta.key,
            size,
            content_type: meta.content_type,
            user_metadata: meta.user_metadata,
            tags: meta.tags,
            expected_md5_hex: file
                .md5_checksum
                .as_deref()
                .filter(|md5| md5.len() == 32 && md5.bytes().all(|byte| byte.is_ascii_hexdigit()))
                .map(str::to_ascii_lowercase),
        };
        self.storage.put_restored(&write, Box::new(reader)).await?;
        Ok(Outcome::Restored { bytes: size })
    }
}

/// Cancel `cancel` once an operator has asked for the restore to stop.
async fn watch_stop_requests<S: BackupStorage>(storage: Arc<S>, cancel: CancellationToken) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(CANCEL_POLL) => {}
        }
        if matches!(storage.load_cursor(CANCEL_RECORD).await, Ok(Some(_))) {
            cancel.cancel();
            return;
        }
    }
}

/// Whether the object a file records belongs to the request.
fn in_scope(meta: &ObjectMeta, request: &Resolved) -> bool {
    meta.bucket == request.bucket && meta.key.starts_with(&request.prefix)
}

/// Whether a listed file may belong to the request. This only narrows the search; the metadata blob
/// decides.
fn is_candidate(file: &DriveFile, source: Source, request: &Resolved) -> bool {
    let property = |name: &str| file.app_properties.get(name).map(String::as_str);
    match source {
        Source::Backup => {
            property(PROP_KIND) == Some(KIND_BACKUP) && property(PROP_BUCKET).is_none_or(|bucket| bucket == request.bucket)
        }
        Source::Tier => {
            property(PROP_KIND) == Some(KIND_TIER)
                && property(PROP_BUCKET) == Some(request.bucket.as_str())
                && property(PROP_DEPLOYMENT) == Some(request.source_deployment_id.as_str())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(bucket: &str) -> RestoreRequest {
        RestoreRequest {
            bucket: bucket.to_string(),
            prefix: None,
            target_bucket: None,
            overwrite: false,
            source_deployment_id: None,
        }
    }

    #[test]
    fn a_request_defaults_to_its_own_bucket_and_deployment() {
        let resolved = request("photos").resolve("dep-1").expect("resolve");
        assert_eq!(resolved.target_bucket, "photos");
        assert_eq!(resolved.source_deployment_id, "dep-1");
        assert_eq!(resolved.prefix, "");
        assert!(!resolved.overwrite);
    }

    #[test]
    fn malformed_requests_are_refused() {
        for bad in [
            request(""),
            request("a/b"),
            request("bad\u{7}"),
            RestoreRequest {
                target_bucket: Some("x/y".to_string()),
                ..request("photos")
            },
            RestoreRequest {
                prefix: Some("p".repeat(MAX_PREFIX_BYTES + 1)),
                ..request("photos")
            },
            RestoreRequest {
                source_deployment_id: Some("a b".to_string()),
                ..request("photos")
            },
            RestoreRequest {
                source_deployment_id: Some(String::new()),
                ..request("photos")
            },
        ] {
            assert!(matches!(bad.resolve("dep-1"), Err(RestoreError::InvalidRequest(_))), "{bad:?}");
        }
    }

    #[test]
    fn unknown_request_fields_are_refused() {
        assert!(serde_json::from_str::<RestoreRequest>(r#"{"bucket":"b","overwrite":true}"#).is_ok());
        assert!(serde_json::from_str::<RestoreRequest>(r#"{"bucket":"b","overwrite ":true}"#).is_err());
        assert!(serde_json::from_str::<RestoreRequest>(r#"{"prefix":"p"}"#).is_err(), "bucket is required");
    }

    #[test]
    fn status_records_round_trip_and_garbage_is_ignored() {
        let mut status = RestoreStatus::started(&request("photos").resolve("dep-1").expect("resolve"));
        status.record_failure("drive_http");
        let decoded = RestoreStatus::decode(&status.encode().expect("encode")).expect("decode");
        assert_eq!(decoded, status);
        assert!(RestoreStatus::decode(b"v2\n{}").is_none());
        assert!(RestoreStatus::decode(b"v1\nnot json").is_none());
    }
}
