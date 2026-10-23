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

//! Reports object changes to the Google Drive backup fast path.
//!
//! The call is synchronous, non-blocking, and infallible: it returns nothing, so no S3 request can
//! fail or wait because of backup. With the `gdrive` feature off, or backup not running, it does nothing.

#[cfg(feature = "gdrive")]
pub(crate) fn notify_object_changed(bucket: &str, key: &str) {
    rustfs_backup::notify_object_changed(bucket, key);
}

#[cfg(not(feature = "gdrive"))]
pub(crate) fn notify_object_changed(_bucket: &str, _key: &str) {}

#[cfg(test)]
mod tests {
    use super::notify_object_changed;

    #[cfg(not(feature = "gdrive"))]
    #[test]
    fn reporting_a_change_is_always_a_no_op_without_the_gdrive_feature() {
        notify_object_changed("bucket", "key");
    }

    // One test owns the process-wide hook, so installing it cannot race another test.
    #[cfg(feature = "gdrive")]
    #[test]
    fn reporting_a_change_is_a_no_op_until_backup_runs_then_feeds_the_fast_path() {
        use rustfs_backup::BucketSelector;
        use rustfs_backup::hint::{channel, install};
        use rustfs_backup::stats::BackupStats;
        use std::sync::Arc;

        // Backup is disabled by default: the S3 hook must neither panic nor wait.
        notify_object_changed("bucket", "before-install");

        let (sender, mut receiver) = channel(4, BucketSelector::All, Arc::new(BackupStats::default()));
        assert!(install(sender), "the hook is installed once per process");
        notify_object_changed("bucket", "key");

        let hint = receiver.try_recv().expect("the hint reaches the fast-path queue");
        assert_eq!((hint.bucket.as_str(), hint.key.as_str()), ("bucket", "key"));
        assert!(receiver.try_recv().is_err(), "the call before installation queued nothing");
    }
}
