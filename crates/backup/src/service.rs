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

//! The long-running backup service: one reconcile pass every interval, resumed sooner when a pass
//! pauses on the upload budget.

use crate::budget::DailyBudget;
use crate::config::BackupConfig;
use crate::error::BackupError;
use crate::fast_path::FastPath;
use crate::gc::{Collector, GcReport};
use crate::hint::{HINT_QUEUE_CAPACITY, HintReceiver, HintSender, channel};
use crate::layout::DriveLayout;
use crate::reconciler::{CycleEnd, CycleReport, LEADER_LOCK_TIMEOUT, Reconciler};
use crate::report::ServiceReport;
use crate::restore::{RestoreCancel, RestoreError, RestoreRequest, RestoreStatus, Restorer};
use crate::stats::{BackupStats, StatsSnapshot};
use crate::storage::BackupStorage;
use crate::worker::Worker;
use crate::{
    EVENT_BACKUP_CYCLE_FAILED, EVENT_BACKUP_CYCLE_FINISHED, EVENT_BACKUP_GC_FAILED, EVENT_BACKUP_GC_FINISHED,
    LOG_COMPONENT_BACKUP, LOG_SUBSYSTEM_GDRIVE,
};
use rustfs_gdrive_client::{DriveClient, DriveClientOptions};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Delay before the first pass so the store finishes starting.
pub const DEFAULT_STARTUP_DELAY: Duration = Duration::from_secs(60);
/// A node that is not the leader checks again this often (or every interval, if shorter).
const NOT_LEADER_RETRY: Duration = Duration::from_secs(5 * 60);
/// Retry after a lost lease or a failed pass setup.
const RETRY_DELAY: Duration = Duration::from_secs(60);
/// Floor for the wait after a paused pass.
const MIN_RESUME_DELAY: Duration = Duration::from_secs(30);
const SECONDS_PER_DAY: u64 = 24 * 60 * 60;
/// How often a node re-reads the cluster-wide pause flag, so a pause or resume reaches every node.
const CONTROL_POLL: Duration = Duration::from_secs(30);
/// Name under which the pause flag is kept next to the bucket cursors. It is not a valid bucket name
/// (buckets cannot contain an underscore), so it can never collide with a cursor.
const CONTROL_RECORD: &str = "_control";
const CONTROL_PREFIX: &[u8] = b"v1\n";
const CONTROL_PAUSED: &[u8] = b"paused";
const CONTROL_RUNNING: &[u8] = b"running";

impl CycleEnd {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::NotLeader => "not_leader",
            Self::Paused { .. } => "paused",
            Self::ItemLimit => "item_limit",
            Self::Aborted { class } => class,
            Self::LeaseLost => "lease_lost",
            Self::OperatorPaused => "operator_paused",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Time to wait before the next pass.
fn next_wait(end: CycleEnd, interval: Duration) -> Duration {
    match end {
        CycleEnd::Completed | CycleEnd::ItemLimit | CycleEnd::Aborted { .. } => interval,
        CycleEnd::NotLeader => interval.min(NOT_LEADER_RETRY),
        CycleEnd::Paused { retry_after } => retry_after.max(MIN_RESUME_DELAY),
        CycleEnd::LeaseLost => interval.min(RETRY_DELAY),
        // Resume promptly once the operator lifts the pause.
        CycleEnd::OperatorPaused => CONTROL_POLL,
        CycleEnd::Cancelled => Duration::ZERO,
    }
}

/// How long the reconcile loop sleeps before it looks again. While paused no pass runs, so `due` never
/// advances and the time to it is zero once it passes; wait a full control poll then, or the loop spins.
fn reconcile_nap(paused: bool, due: Instant, now: Instant, control_poll: Duration) -> Duration {
    if paused {
        control_poll
    } else {
        due.saturating_duration_since(now).min(control_poll)
    }
}

pub struct BackupService<S: BackupStorage> {
    storage: Arc<S>,
    budget: Arc<DailyBudget>,
    /// Wakes the reconcile loop for an operator-requested pass.
    reconcile_now: Notify,
    reconciler: Reconciler<S>,
    collector: Arc<Collector<S>>,
    fast_path: FastPath<S>,
    hints: HintSender,
    /// Taken by the first `run`; hints queued before that wait here.
    hint_receiver: Mutex<Option<HintReceiver>>,
    buckets: crate::config::BucketSelector,
    stats: Arc<BackupStats>,
    restorer: Arc<Restorer<S>>,
    /// Cancelled when `run` is told to stop, so a restore in the background stops with the service.
    shutdown: CancellationToken,
    interval: Duration,
    startup_delay: Duration,
    gc_interval: Duration,
    control_poll: Duration,
}

impl<S: BackupStorage> BackupService<S> {
    /// Build the service and its Drive client. No network call happens here.
    pub fn new(config: &BackupConfig, storage: Arc<S>) -> Result<Self, BackupError> {
        let options = DriveClientOptions {
            shared_drive_id: Some(config.shared_drive_id.clone()),
            max_requests_per_second: Some(config.qps),
            ..DriveClientOptions::default()
        };
        let drive = DriveClient::from_service_account_json(config.credentials.expose(), options)?;
        Ok(Self::with_client(config, storage, drive))
    }

    /// Build the service around an existing Drive client (tests point it at `FakeDrive`).
    pub fn with_client(config: &BackupConfig, storage: Arc<S>, drive: DriveClient) -> Self {
        let stats = Arc::new(BackupStats::default());
        let layout = Arc::new(DriveLayout::new(config.base_folder_id().to_string(), config.deployment_id.clone()));
        let budget = Arc::new(DailyBudget::new(config.max_daily_upload_bytes));
        let worker = Arc::new(Worker::new(storage.clone(), drive.clone(), layout.clone(), budget.clone()));
        let retention = Duration::from_secs(config.delete_retention_days.saturating_mul(SECONDS_PER_DAY));
        let restorer = Arc::new(Restorer::new(
            storage.clone(),
            drive.clone(),
            config.base_folder_id().to_string(),
            config.deployment_id.clone(),
            config.workers,
        ));
        let collector = Arc::new(Collector::new(storage.clone(), drive, layout, stats.clone(), retention));
        let fast_path = FastPath::new(storage.clone(), worker.clone(), collector.clone(), stats.clone(), config.workers);
        let (hints, hint_receiver) = channel(HINT_QUEUE_CAPACITY, config.buckets.clone(), stats.clone());
        let reconciler = Reconciler::new(storage.clone(), worker, config.buckets.clone(), config.workers, stats.clone());
        Self {
            storage,
            budget,
            reconcile_now: Notify::new(),
            reconciler,
            collector,
            fast_path,
            hints,
            hint_receiver: Mutex::new(Some(hint_receiver)),
            buckets: config.buckets.clone(),
            stats,
            restorer,
            shutdown: CancellationToken::new(),
            interval: config.reconcile_interval,
            startup_delay: DEFAULT_STARTUP_DELAY,
            gc_interval: config.gc_interval,
            control_poll: CONTROL_POLL,
        }
    }

    pub fn with_startup_delay(mut self, delay: Duration) -> Self {
        self.startup_delay = delay;
        self
    }

    pub fn with_control_poll(mut self, poll: Duration) -> Self {
        self.control_poll = poll;
        self
    }

    /// Producer handle of the fast-path queue; install it with [`crate::hint::install`] so S3 requests can report changes.
    pub fn hint_sender(&self) -> HintSender {
        self.hints.clone()
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        self.stats.snapshot()
    }

    /// Operator-facing status of this node's service.
    pub fn report(&self) -> ServiceReport {
        ServiceReport::collect(&self.stats, &self.budget)
    }

    pub fn is_paused(&self) -> bool {
        self.stats.is_paused()
    }

    /// Pause or resume the backup cluster-wide. The flag is persisted, so every node (and a restarted
    /// one) picks it up within [`CONTROL_POLL`]; this node applies it immediately. A pause stops new
    /// passes, the fast path and delete sweeps; uploads already in flight finish.
    pub async fn set_paused(&self, paused: bool) -> Result<(), BackupError> {
        let mut record = CONTROL_PREFIX.to_vec();
        record.extend_from_slice(if paused { CONTROL_PAUSED } else { CONTROL_RUNNING });
        self.storage.save_cursor(CONTROL_RECORD, record).await?;
        self.stats.set_paused(paused);
        if !paused {
            self.reconcile_now.notify_one();
        }
        Ok(())
    }

    /// Ask the reconcile loop for a pass now instead of at the next interval. Returns `false`, doing
    /// nothing, while the backup is paused. The pass runs on this node and does work only if this
    /// node can take the backup leadership.
    pub fn request_reconcile(&self) -> bool {
        if self.stats.is_paused() {
            return false;
        }
        self.reconcile_now.notify_one();
        true
    }

    /// Adopt the persisted pause flag. An unreadable or unrecognised record keeps the current state,
    /// so a transient storage error can neither pause nor resume the backup.
    pub(crate) async fn refresh_control(&self) {
        let Ok(Some(data)) = self.storage.load_cursor(CONTROL_RECORD).await else {
            return;
        };
        match data.strip_prefix(CONTROL_PREFIX) {
            Some(CONTROL_PAUSED) => self.stats.set_paused(true),
            Some(CONTROL_RUNNING) => self.stats.set_paused(false),
            _ => {}
        }
    }

    /// Start restoring a bucket from Drive in the background. It takes the cluster-wide backup lock for
    /// its whole run (no pass or sweep runs beside it), so it fails with [`RestoreError::NotLeader`]
    /// while another node's pass holds the lock; pause the backup and retry.
    pub async fn start_restore(&self, request: &RestoreRequest) -> Result<RestoreStatus, RestoreError> {
        self.restorer.start(request, self.shutdown.child_token()).await
    }

    /// Progress of the latest restore, from this node or the config store.
    pub async fn restore_status(&self) -> RestoreStatus {
        self.restorer.status().await
    }

    /// Ask the running restore, on any node, to stop.
    pub async fn cancel_restore(&self) -> Result<RestoreCancel, BackupError> {
        self.restorer.cancel().await
    }

    /// Run a single pass now.
    pub async fn run_once(&self, cancel: &CancellationToken) -> Result<CycleReport, BackupError> {
        self.reconciler.run_cycle(cancel).await
    }

    /// Run one delete-GC sweep now. `Ok(None)` when another node leads.
    pub async fn gc_once(&self, cancel: &CancellationToken) -> Result<Option<GcReport>, BackupError> {
        let Some(lease) = self.storage.acquire_leader(LEADER_LOCK_TIMEOUT).await? else {
            return Ok(None);
        };
        let buckets: Vec<String> = self
            .storage
            .list_buckets()
            .await?
            .into_iter()
            .filter(|bucket| self.buckets.includes(bucket))
            .collect();
        self.collector.sweep(&buckets, lease.as_ref(), cancel).await.map(Some)
    }

    /// Handle one queued hint now (the fast path does this for each hint it receives).
    pub async fn handle_hint(&self, hint: &crate::hint::Hint) {
        self.fast_path.handle(hint).await;
    }

    /// Run reconcile passes, delete-GC sweeps and the hint fast path until `cancel` fires.
    pub async fn run(&self, cancel: CancellationToken) {
        let receiver = self
            .hint_receiver
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let fast_path = async {
            if let Some(receiver) = receiver {
                self.fast_path.run(receiver, &cancel).await;
            }
        };
        let propagate_stop = async {
            cancel.cancelled().await;
            self.shutdown.cancel();
        };
        tokio::join!(self.reconcile_loop(&cancel), fast_path, self.control_loop(&cancel), propagate_stop);
    }

    /// Keep the pause flag current while a pass runs, so a pause set through another node also stops a
    /// long pass on this one.
    async fn control_loop(&self, cancel: &CancellationToken) {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(self.control_poll) => {}
            }
            self.refresh_control().await;
        }
    }

    async fn reconcile_loop(&self, cancel: &CancellationToken) {
        self.refresh_control().await;
        let mut due = Instant::now() + self.startup_delay;
        let mut last_gc: Option<Instant> = None;
        loop {
            let nap = reconcile_nap(self.stats.is_paused(), due, Instant::now(), self.control_poll);
            let requested = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = self.reconcile_now.notified() => true,
                _ = tokio::time::sleep(nap) => false,
            };
            if self.stats.is_paused() || !(requested || Instant::now() >= due) {
                continue;
            }
            let wait = match self.reconciler.run_cycle(cancel).await {
                Ok(report) => {
                    self.log_cycle(&report);
                    if report.end == CycleEnd::Cancelled {
                        return;
                    }
                    next_wait(report.end, self.interval)
                }
                Err(err) => {
                    warn!(
                        event = EVENT_BACKUP_CYCLE_FAILED,
                        component = LOG_COMPONENT_BACKUP,
                        subsystem = LOG_SUBSYSTEM_GDRIVE,
                        class = err.class(),
                        "Backup pass could not start"
                    );
                    self.interval.min(RETRY_DELAY)
                }
            };
            due = Instant::now() + wait;
            if !self.stats.is_paused() && last_gc.is_none_or(|at| at.elapsed() >= self.gc_interval) && !cancel.is_cancelled() {
                last_gc = self.run_gc(cancel).await.or(last_gc);
            }
        }
    }

    /// One logged sweep. Returns when it ran as leader, so a node that did not lead tries again after the next pass.
    async fn run_gc(&self, cancel: &CancellationToken) -> Option<Instant> {
        match self.gc_once(cancel).await {
            Ok(Some(report)) => {
                info!(
                    event = EVENT_BACKUP_GC_FINISHED,
                    component = LOG_COMPONENT_BACKUP,
                    subsystem = LOG_SUBSYSTEM_GDRIVE,
                    result = report.end.label(),
                    buckets = report.buckets,
                    scanned = report.scanned,
                    marked = report.marked,
                    cleared = report.cleared,
                    trashed = report.trashed,
                    failed = report.failed,
                    "Backup delete sweep finished"
                );
                (report.end == CycleEnd::Completed).then(Instant::now)
            }
            Ok(None) => None,
            Err(err) => {
                warn!(
                    event = EVENT_BACKUP_GC_FAILED,
                    component = LOG_COMPONENT_BACKUP,
                    subsystem = LOG_SUBSYSTEM_GDRIVE,
                    class = err.class(),
                    "Backup delete sweep could not start"
                );
                None
            }
        }
    }

    fn log_cycle(&self, report: &CycleReport) {
        if report.end == CycleEnd::NotLeader {
            return;
        }
        if report.end == CycleEnd::ItemLimit {
            error!(
                event = EVENT_BACKUP_CYCLE_FINISHED,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                result = report.end.label(),
                uploaded = report.uploaded,
                "Backup stopped: the Shared Drive item limit is reached; free items to resume"
            );
            return;
        }
        info!(
            event = EVENT_BACKUP_CYCLE_FINISHED,
            component = LOG_COMPONENT_BACKUP,
            subsystem = LOG_SUBSYSTEM_GDRIVE,
            result = report.end.label(),
            buckets = report.buckets,
            scanned = report.scanned,
            uploaded = report.uploaded,
            bytes_uploaded = report.bytes_uploaded,
            tier_linked = report.tier_linked,
            up_to_date = report.up_to_date,
            skipped_ssec = report.skipped_ssec,
            superseded = report.superseded,
            failed = report.failed,
            hints_dropped = self.stats.snapshot().hints_dropped,
            "Backup pass finished"
        );
    }
}

impl<S: BackupStorage> BackupService<S> {
    /// Run the service on the Tokio runtime until `cancel` fires.
    pub fn spawn(self: Arc<Self>, cancel: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move { self.run(cancel).await })
    }
}

/// The service as the server runs it.
pub type EcBackupService = BackupService<crate::storage_api::EcStoreBackend>;

static INSTALLED: OnceLock<Arc<EcBackupService>> = OnceLock::new();

/// Make `service` the process-wide instance the admin API controls. Only the first call takes effect.
pub fn install_service(service: Arc<EcBackupService>) -> bool {
    INSTALLED.set(service).is_ok()
}

/// The running service, or `None` while backup is disabled.
pub fn installed_service() -> Option<Arc<EcBackupService>> {
    INSTALLED.get().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_follow_the_reason_the_pass_ended() {
        let interval = Duration::from_secs(6 * 3600);
        assert_eq!(next_wait(CycleEnd::Completed, interval), interval);
        assert_eq!(next_wait(CycleEnd::NotLeader, interval), NOT_LEADER_RETRY);
        assert_eq!(next_wait(CycleEnd::NotLeader, Duration::from_secs(90)), Duration::from_secs(90));
        assert_eq!(next_wait(CycleEnd::LeaseLost, interval), RETRY_DELAY);
        assert_eq!(
            next_wait(
                CycleEnd::Paused {
                    retry_after: Duration::from_secs(3)
                },
                interval
            ),
            MIN_RESUME_DELAY
        );
        assert_eq!(
            next_wait(
                CycleEnd::Paused {
                    retry_after: Duration::from_secs(7200)
                },
                interval
            ),
            Duration::from_secs(7200)
        );
        assert_eq!(next_wait(CycleEnd::Cancelled, interval), Duration::ZERO);
    }

    #[test]
    fn a_paused_loop_never_naps_for_zero() {
        let poll = Duration::from_secs(30);
        let now = Instant::now();
        let overdue = now.checked_sub(Duration::from_secs(5)).unwrap_or(now);
        assert_eq!(reconcile_nap(true, overdue, now, poll), poll);
        assert_eq!(reconcile_nap(true, now + Duration::from_secs(1), now, poll), poll);
        assert_eq!(reconcile_nap(false, overdue, now, poll), Duration::ZERO);
        assert_eq!(reconcile_nap(false, now + Duration::from_secs(1), now, poll), Duration::from_secs(1));
        assert_eq!(reconcile_nap(false, now + Duration::from_secs(3600), now, poll), poll);
    }
}
