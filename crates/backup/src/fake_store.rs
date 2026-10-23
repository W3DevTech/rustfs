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

//! In-memory [`BackupStorage`] for unit tests.

use crate::error::StoreError;
use crate::status::{read_from_metadata, stamp_metadata};
use crate::storage::{BackupStorage, LeaderLease, ObjectBody, ObjectVersion, RestoreReader, RestoreWrite, WalkReceiver};
use async_trait::async_trait;
use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct FakeObject {
    pub body: Vec<u8>,
    pub etag: String,
    pub metadata: HashMap<String, String>,
    pub transitioned: bool,
    /// Tier-side object version of a transitioned object (a Drive file ID for a Drive tier).
    pub tier_remote_version: Option<String>,
    pub ssec: bool,
    pub delete_marker: bool,
    pub content_type: Option<String>,
    pub user_metadata: BTreeMap<String, String>,
    pub mod_time_unix: i64,
}

#[derive(Default)]
struct Inner {
    buckets: BTreeMap<String, BTreeMap<String, FakeObject>>,
    cursors: HashMap<String, Vec<u8>>,
    /// Overwrite this object with these bytes right after the next `open` returns.
    overwrite_after_open: Option<(String, String, Vec<u8>)>,
    /// Overwrite this object with these bytes right before the next `stamp` is applied.
    overwrite_before_stamp: Option<(String, String, Vec<u8>)>,
    next_etag: u64,
}

#[derive(Default)]
pub struct FakeStore {
    inner: Mutex<Inner>,
    leader_held: Arc<AtomicBool>,
    lease_lost: Arc<AtomicBool>,
    /// The next this-many stamps fail, as if the node crashed between upload and stamp.
    stamp_failures: AtomicU32,
    /// Writes accepted by `put_restored`, in order, with the digest each one asked the body to match.
    restored: Mutex<Vec<RestoreWrite>>,
    /// The next this-many restore writes fail.
    put_failures: AtomicU32,
    /// Milliseconds every restore write waits before it is applied.
    put_delay_ms: AtomicU64,
}

struct FakeLease {
    held: Arc<AtomicBool>,
    lost: Arc<AtomicBool>,
}

impl LeaderLease for FakeLease {
    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }
}

impl Drop for FakeLease {
    fn drop(&mut self) {
        self.held.store(false, Ordering::SeqCst);
    }
}

impl FakeStore {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("fake store lock")
    }

    pub fn put(&self, bucket: &str, key: &str, body: &[u8]) {
        let mut inner = self.lock();
        inner.next_etag += 1;
        let etag = format!("etag{}", inner.next_etag);
        inner.buckets.entry(bucket.to_string()).or_default().insert(
            key.to_string(),
            FakeObject {
                body: body.to_vec(),
                etag,
                metadata: HashMap::new(),
                transitioned: false,
                tier_remote_version: None,
                ssec: false,
                delete_marker: false,
                content_type: Some("text/plain".to_string()),
                user_metadata: BTreeMap::from([("x-amz-meta-origin".to_string(), "test".to_string())]),
                mod_time_unix: 1_700_000_000,
            },
        );
    }

    /// Delete an object, as a plain DELETE does in an unversioned bucket.
    pub fn remove(&self, bucket: &str, key: &str) {
        if let Some(objects) = self.lock().buckets.get_mut(bucket) {
            objects.remove(key);
        }
    }

    /// Replace an object's content. A new PUT writes fresh metadata, so any recorded status is gone.
    pub fn overwrite(&self, bucket: &str, key: &str, body: &[u8]) {
        self.put(bucket, key, body);
    }

    /// Replace the content but keep the old status record, as when a stale stamp lands after a PUT.
    pub fn overwrite_keeping_status(&self, bucket: &str, key: &str, body: &[u8]) {
        let status = self.object(bucket, key).metadata;
        self.put(bucket, key, body);
        self.edit(bucket, key, |object| object.metadata = status);
    }

    pub fn edit(&self, bucket: &str, key: &str, change: impl FnOnce(&mut FakeObject)) {
        let mut inner = self.lock();
        let object = inner
            .buckets
            .get_mut(bucket)
            .and_then(|objects| objects.get_mut(key))
            .expect("object to edit exists");
        change(object);
    }

    pub fn object(&self, bucket: &str, key: &str) -> FakeObject {
        self.lock()
            .buckets
            .get(bucket)
            .and_then(|objects| objects.get(key))
            .expect("object exists")
            .clone()
    }

    pub fn status(&self, bucket: &str, key: &str) -> crate::status::StatusRead {
        read_from_metadata(&self.object(bucket, key).metadata)
    }

    pub fn cursor(&self, bucket: &str) -> Option<Vec<u8>> {
        self.lock().cursors.get(bucket).cloned()
    }

    pub fn set_cursor(&self, bucket: &str, data: Vec<u8>) {
        self.lock().cursors.insert(bucket.to_string(), data);
    }

    /// Keys of `bucket`, in order.
    pub fn keys(&self, bucket: &str) -> Vec<String> {
        self.lock()
            .buckets
            .get(bucket)
            .map(|objects| objects.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Make every restore write take at least `delay`, so a restore stays running long enough to observe.
    pub fn delay_puts(&self, delay: Duration) {
        self.put_delay_ms
            .store(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX), Ordering::SeqCst);
    }

    pub fn fail_next_puts(&self, count: u32) {
        self.put_failures.store(count, Ordering::SeqCst);
    }

    /// Every write `put_restored` accepted.
    pub fn restored_writes(&self) -> Vec<RestoreWrite> {
        self.restored.lock().expect("restored writes lock").clone()
    }

    pub fn fail_next_stamps(&self, count: u32) {
        self.stamp_failures.store(count, Ordering::SeqCst);
    }

    pub fn overwrite_after_next_open(&self, bucket: &str, key: &str, body: &[u8]) {
        self.lock().overwrite_after_open = Some((bucket.to_string(), key.to_string(), body.to_vec()));
    }

    pub fn overwrite_before_next_stamp(&self, bucket: &str, key: &str, body: &[u8]) {
        self.lock().overwrite_before_stamp = Some((bucket.to_string(), key.to_string(), body.to_vec()));
    }

    /// Pretend another node leads.
    pub fn hold_leadership(&self) {
        self.leader_held.store(true, Ordering::SeqCst);
    }

    /// Undo [`Self::hold_leadership`].
    pub fn release_leadership(&self) {
        self.leader_held.store(false, Ordering::SeqCst);
    }

    pub fn lose_lease(&self) {
        self.lease_lost.store(true, Ordering::SeqCst);
    }

    pub fn leader_held(&self) -> bool {
        self.leader_held.load(Ordering::SeqCst)
    }

    fn version_of(bucket: &str, key: &str, object: &FakeObject) -> ObjectVersion {
        ObjectVersion {
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: None,
            etag: object.etag.clone(),
            size: u64::try_from(object.body.len()).ok(),
            mod_time_unix: Some(object.mod_time_unix),
            content_type: object.content_type.clone(),
            user_metadata: object.user_metadata.clone(),
            tags: String::new(),
            delete_marker: object.delete_marker,
            transitioned: object.transitioned,
            tier_remote_version: object.tier_remote_version.clone(),
            ssec: object.ssec,
            status: read_from_metadata(&object.metadata),
        }
    }
}

#[async_trait]
impl BackupStorage for FakeStore {
    async fn list_buckets(&self) -> Result<Vec<String>, StoreError> {
        Ok(self.lock().buckets.keys().cloned().collect())
    }

    async fn walk_latest(
        &self,
        bucket: &str,
        marker: Option<String>,
        _cancel: CancellationToken,
    ) -> Result<WalkReceiver, StoreError> {
        let inner = self.lock();
        let objects = inner.buckets.get(bucket).ok_or(StoreError::NotFound)?;
        let entries: Vec<ObjectVersion> = objects
            .iter()
            .filter(|(key, _)| marker.as_deref().is_none_or(|marker| key.as_str() > marker))
            .map(|(key, object)| Self::version_of(bucket, key, object))
            .collect();
        let (tx, rx) = mpsc::channel(entries.len().max(1));
        for entry in entries {
            tx.try_send(Ok(entry)).expect("channel sized for every entry");
        }
        Ok(rx)
    }

    async fn stat(&self, bucket: &str, key: &str, _version_id: Option<&str>) -> Result<ObjectVersion, StoreError> {
        let inner = self.lock();
        let object = inner
            .buckets
            .get(bucket)
            .and_then(|objects| objects.get(key))
            .ok_or(StoreError::NotFound)?;
        if object.delete_marker {
            return Err(StoreError::NotFound);
        }
        Ok(Self::version_of(bucket, key, object))
    }

    async fn open(&self, version: &ObjectVersion) -> Result<ObjectBody, StoreError> {
        let (body, observed, pending) = {
            let mut inner = self.lock();
            let object = inner
                .buckets
                .get(&version.bucket)
                .and_then(|objects| objects.get(&version.key))
                .ok_or(StoreError::NotFound)?;
            let observed = Self::version_of(&version.bucket, &version.key, object);
            let body = object.body.clone();
            (body, observed, inner.overwrite_after_open.take())
        };
        if let Some((bucket, key, bytes)) = pending {
            self.overwrite(&bucket, &key, &bytes);
        }
        Ok(ObjectBody {
            reader: Box::new(Cursor::new(body)),
            version: observed,
        })
    }

    async fn stamp(&self, version: &ObjectVersion, status_value: &str) -> Result<(), StoreError> {
        if self
            .stamp_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
            .is_ok()
        {
            return Err(StoreError::Failed("injected stamp failure".to_string()));
        }
        let pending = self.lock().overwrite_before_stamp.take();
        if let Some((bucket, key, bytes)) = pending {
            self.overwrite(&bucket, &key, &bytes);
        }
        let mut inner = self.lock();
        let object = inner
            .buckets
            .get_mut(&version.bucket)
            .and_then(|objects| objects.get_mut(&version.key))
            .ok_or(StoreError::NotFound)?;
        if object.etag != version.etag {
            return Err(StoreError::Changed);
        }
        object.metadata.extend(stamp_metadata(status_value));
        Ok(())
    }

    async fn put_restored(&self, write: &RestoreWrite, mut reader: RestoreReader) -> Result<(), StoreError> {
        let delay = self.put_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if self
            .put_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
            .is_ok()
        {
            return Err(StoreError::Failed("injected put failure".to_string()));
        }
        let mut body = Vec::new();
        reader
            .read_to_end(&mut body)
            .await
            .map_err(|err| StoreError::Failed(err.to_string()))?;
        if u64::try_from(body.len()).ok() != Some(write.size) {
            return Err(StoreError::Failed("body length differs from the declared size".to_string()));
        }
        self.put(&write.bucket, &write.key, &body);
        self.edit(&write.bucket, &write.key, |object| {
            object.content_type = write.content_type.clone();
            object.user_metadata = write.user_metadata.clone();
        });
        self.restored.lock().expect("restored writes lock").push(write.clone());
        Ok(())
    }

    async fn load_cursor(&self, bucket: &str) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.cursor(bucket))
    }

    async fn save_cursor(&self, bucket: &str, data: Vec<u8>) -> Result<(), StoreError> {
        self.set_cursor(bucket, data);
        Ok(())
    }

    async fn clear_cursor(&self, bucket: &str) -> Result<(), StoreError> {
        self.lock().cursors.remove(bucket);
        Ok(())
    }

    async fn acquire_leader(&self, _timeout: Duration) -> Result<Option<Box<dyn LeaderLease>>, StoreError> {
        if self.leader_held.swap(true, Ordering::SeqCst) {
            return Ok(None);
        }
        Ok(Some(Box::new(FakeLease {
            held: self.leader_held.clone(),
            lost: self.lease_lost.clone(),
        })))
    }
}
