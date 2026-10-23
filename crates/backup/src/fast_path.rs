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

//! Consumer of the change hints: brings one key's backup up to date right after the S3 request.
//!
//! A hint carries no state. The consumer reads the key's current latest version and applies the
//! same rules as the reconcile pass (upload what is missing or stale, link tiered data), or, when the
//! key is gone, starts the retention clock of its backup copy. Anything it cannot finish (budget
//! spent, Drive error) is left for the reconcile pass; nothing here is a correctness requirement.

use crate::error::{BackupError, StoreError};
use crate::gc::Collector;
use crate::hint::{Hint, HintReceiver};
use crate::stats::BackupStats;
use crate::storage::BackupStorage;
use crate::worker::Worker;
use crate::{EVENT_BACKUP_HINT_FAILED, LOG_COMPONENT_BACKUP, LOG_SUBSYSTEM_GDRIVE};
use futures::StreamExt;
use futures::stream;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

pub struct FastPath<S: BackupStorage> {
    storage: Arc<S>,
    worker: Arc<Worker<S>>,
    collector: Arc<Collector<S>>,
    stats: Arc<BackupStats>,
    concurrency: usize,
}

impl<S: BackupStorage> FastPath<S> {
    pub fn new(
        storage: Arc<S>,
        worker: Arc<Worker<S>>,
        collector: Arc<Collector<S>>,
        stats: Arc<BackupStats>,
        concurrency: usize,
    ) -> Self {
        Self {
            storage,
            worker,
            collector,
            stats,
            concurrency: concurrency.max(1),
        }
    }

    /// Handle hints until `cancel` fires or every sender is gone.
    pub async fn run(&self, receiver: HintReceiver, cancel: &CancellationToken) {
        let hints = stream::unfold(receiver, |mut receiver| async move { receiver.recv().await.map(|hint| (hint, receiver)) });
        let handled = hints
            .map(|hint| async move { self.handle(&hint).await })
            .buffer_unordered(self.concurrency)
            .for_each(|()| async {});
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {}
            _ = handled => {}
        }
    }

    /// Bring one key up to date. Failures are counted and logged; the reconcile pass retries them.
    pub async fn handle(&self, hint: &Hint) {
        self.stats.record_hint_handled();
        // Paused by an operator: leave the key to the reconcile pass that runs after the resume.
        if self.stats.is_paused() {
            return;
        }
        if let Err(err) = self.apply(hint).await {
            self.stats.record_failure(err.class());
            debug!(
                event = EVENT_BACKUP_HINT_FAILED,
                component = LOG_COMPONENT_BACKUP,
                subsystem = LOG_SUBSYSTEM_GDRIVE,
                bucket = %hint.bucket,
                class = err.class(),
                "Backup fast path could not handle a change hint; the reconcile pass retries it"
            );
        }
    }

    async fn apply(&self, hint: &Hint) -> Result<(), BackupError> {
        match self.storage.stat(&hint.bucket, &hint.key, None).await {
            Ok(version) => {
                // A paused outcome (budget spent) is not an error: the reconcile pass resumes the upload.
                let outcome = self.worker.process(&version).await?;
                self.stats.record_outcome(&outcome);
            }
            // The latest version is gone or is a delete marker. A delete of one version of a versioned
            // key that leaves an older version current takes the `Ok` branch above and re-uploads it.
            Err(StoreError::NotFound) => {
                self.collector.mark_deleted(&hint.bucket, &hint.key).await?;
            }
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }
}
