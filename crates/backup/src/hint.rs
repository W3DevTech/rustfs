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

//! Fast-path change hints.
//!
//! The S3 request path reports "this key changed" through [`notify_object_changed`]. The call never
//! waits and never fails: it checks a process-wide handle, filters by the configured buckets, and
//! tries to push onto a bounded queue. A full queue drops the hint and counts it; the reconcile pass
//! finds the object anyway, so a hint is only a latency optimisation.

use crate::config::BucketSelector;
use crate::stats::BackupStats;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

/// Hints that can wait for the fast path before new ones are dropped.
pub const HINT_QUEUE_CAPACITY: usize = 4096;

/// A key whose latest version may have changed or disappeared. The consumer looks at the object's
/// current state, so one hint covers a write, a copy, a multipart completion, and a delete alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hint {
    pub bucket: String,
    pub key: String,
}

/// Producer side of the hint queue. Cloning is cheap.
#[derive(Clone)]
pub struct HintSender {
    tx: mpsc::Sender<Hint>,
    buckets: Arc<BucketSelector>,
    stats: Arc<BackupStats>,
}

pub type HintReceiver = mpsc::Receiver<Hint>;

/// A queue that holds `capacity` hints for the given buckets.
pub fn channel(capacity: usize, buckets: BucketSelector, stats: Arc<BackupStats>) -> (HintSender, HintReceiver) {
    let (tx, rx) = mpsc::channel(capacity.max(1));
    (
        HintSender {
            tx,
            buckets: Arc::new(buckets),
            stats,
        },
        rx,
    )
}

impl HintSender {
    /// Queue a hint without waiting. Returns whether it was queued; callers on the request path ignore it.
    pub fn notify(&self, bucket: &str, key: &str) -> bool {
        if !self.buckets.includes(bucket) {
            return false;
        }
        let hint = Hint {
            bucket: bucket.to_string(),
            key: key.to_string(),
        };
        match self.tx.try_send(hint) {
            Ok(()) => {
                self.stats.record_hint_queued();
                true
            }
            // Full, or the service has stopped: either way the reconcile pass is the backstop.
            Err(_) => {
                self.stats.record_hint_dropped();
                false
            }
        }
    }
}

static HINTS: OnceLock<HintSender> = OnceLock::new();

/// Make `sender` the process-wide hint target. Only the first call takes effect.
pub fn install(sender: HintSender) -> bool {
    HINTS.set(sender).is_ok()
}

/// Tell the backup that `key` in `bucket` changed. A no-op while backup is not running, and always
/// cheap and non-blocking, so it is safe on the S3 request path.
pub fn notify_object_changed(bucket: &str, key: &str) {
    if let Some(sender) = HINTS.get() {
        sender.notify(bucket, key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(capacity: usize, buckets: BucketSelector) -> (HintSender, HintReceiver, Arc<BackupStats>) {
        let stats = Arc::new(BackupStats::default());
        let (sender, rx) = channel(capacity, buckets, stats.clone());
        (sender, rx, stats)
    }

    #[test]
    fn a_full_queue_drops_hints_without_blocking_or_failing() {
        // No async runtime here: if `notify` could wait, this test would hang instead of finishing.
        let (sender, mut rx, stats) = queue(2, BucketSelector::All);

        let queued: Vec<bool> = (0..5).map(|i| sender.notify("photos", &format!("k{i}"))).collect();

        assert_eq!(queued, [true, true, false, false, false]);
        let snapshot = stats.snapshot();
        assert_eq!((snapshot.hints_queued, snapshot.hints_dropped), (2, 3));
        assert_eq!(rx.try_recv().expect("first hint kept").key, "k0");
        assert_eq!(rx.try_recv().expect("second hint kept").key, "k1");
        assert!(rx.try_recv().is_err(), "dropped hints are not queued later");
        assert!(sender.notify("photos", "k5"), "room frees up as the consumer drains");
    }

    #[test]
    fn a_stopped_consumer_does_not_fail_the_sender() {
        let (sender, rx, stats) = queue(2, BucketSelector::All);
        drop(rx);

        assert!(!sender.notify("photos", "a"));
        assert_eq!(stats.snapshot().hints_dropped, 1);
    }

    #[test]
    fn buckets_outside_the_selection_are_ignored_and_not_counted() {
        let selector = BucketSelector::parse("photos").expect("valid selector");
        let (sender, mut rx, stats) = queue(2, selector);

        assert!(!sender.notify("logs", "a"));
        assert!(sender.notify("photos", "b"));

        let snapshot = stats.snapshot();
        assert_eq!((snapshot.hints_queued, snapshot.hints_dropped), (1, 0));
        assert_eq!(rx.try_recv().expect("selected hint queued").bucket, "photos");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn the_global_hook_is_a_no_op_until_installed_then_feeds_the_queue() {
        // Before `install`, the hook must be harmless: backup disabled is the common case.
        notify_object_changed("photos", "ignored");

        let (sender, mut rx, stats) = queue(1, BucketSelector::All);
        assert!(install(sender));
        notify_object_changed("photos", "first");
        notify_object_changed("photos", "overflow");

        assert_eq!(rx.try_recv().expect("hint reaches the queue").key, "first");
        assert!(rx.try_recv().is_err());
        assert_eq!(stats.snapshot().hints_dropped, 1);
        let (other, _rx, _stats) = queue(1, BucketSelector::All);
        assert!(!install(other), "a second installation is refused");
    }
}
