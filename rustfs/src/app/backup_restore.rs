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

//! Write side of a Google Drive restore.
//!
//! Every restored object goes through the internal put entry point, so it is stored the way a client
//! PUT would store it: bucket default encryption, quota, versioning, Object Lock defaults and
//! replication scheduling all apply. Creation events are not published, because a bulk restore would
//! flood notification targets with events for objects that already existed.

use crate::app::object::InternalPutContext;
use crate::app::object_usecase::DefaultObjectUsecase;
use async_trait::async_trait;
use bytes::Bytes;
use rustfs_backup::{RestoreReader, RestoreWrite, RestoreWriter, StoreError};
use std::collections::HashMap;
use std::io;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::ReaderStream;

/// `userIdentity.principalId` an internal write names.
const RESTORE_PRINCIPAL_ID: &str = "rustfs-backup-restore";
const USER_METADATA_PREFIX: &str = "x-amz-meta-";
/// Standard object headers the backup records next to `x-amz-meta-*`.
const CONTENT_HEADERS: [&str; 4] = ["cache-control", "content-disposition", "content-language", "content-encoding"];
const BODY_CHUNK_BYTES: usize = 256 * 1024;
const BODY_QUEUE_CHUNKS: usize = 4;

#[derive(Debug, Default)]
pub(crate) struct AppRestoreWriter;

fn put_context(write: &RestoreWrite) -> InternalPutContext {
    let mut content_headers = HashMap::new();
    if let Some(content_type) = write.content_type.as_deref().filter(|value| !value.is_empty()) {
        content_headers.insert("content-type".to_string(), content_type.to_string());
    }
    let mut user_metadata = HashMap::new();
    for (name, value) in &write.user_metadata {
        if let Some(meta_name) = name.strip_prefix(USER_METADATA_PREFIX) {
            user_metadata.insert(meta_name.to_string(), value.clone());
        } else if CONTENT_HEADERS.contains(&name.as_str()) {
            content_headers.insert(name.clone(), value.clone());
        }
    }
    InternalPutContext {
        bucket: write.bucket.clone(),
        expected_bucket_incarnation_id: None,
        key: write.key.clone(),
        size: Some(write.size),
        expected_md5_hex: write.expected_md5_hex.clone(),
        preserve_etag: None,
        if_absent: false,
        preserve_delete_marker: false,
        content_headers,
        user_metadata,
        tags: Some(write.tags.clone()).filter(|tags| !tags.is_empty()),
        internal_metadata: HashMap::new(),
        emit_events: false,
        principal_id: RESTORE_PRINCIPAL_ID,
    }
}

/// The restore reader is `Send` but not `Sync`, which the put path requires of its body; a pump task
/// feeds a channel whose receiving end is both.
fn body_stream(reader: RestoreReader) -> ReceiverStream<io::Result<Bytes>> {
    let (tx, rx) = tokio::sync::mpsc::channel(BODY_QUEUE_CHUNKS);
    tokio::spawn(async move {
        use futures::StreamExt as _;
        let mut chunks = ReaderStream::with_capacity(reader, BODY_CHUNK_BYTES);
        while let Some(chunk) = chunks.next().await {
            let failed = chunk.is_err();
            // A closed receiver means the write ended; there is nobody left to read.
            if tx.send(chunk).await.is_err() || failed {
                break;
            }
        }
    });
    ReceiverStream::new(rx)
}

#[async_trait]
impl RestoreWriter for AppRestoreWriter {
    async fn put(&self, write: &RestoreWrite, reader: RestoreReader) -> Result<(), StoreError> {
        DefaultObjectUsecase::from_global()
            .internal_put_object(put_context(write), body_stream(reader))
            .await
            .map(|_| ())
            .map_err(|err| StoreError::Failed(format!("{}: {}", err.code.as_str(), err.message)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt as _;
    use std::collections::BTreeMap;

    fn write() -> RestoreWrite {
        RestoreWrite {
            bucket: "photos".to_string(),
            key: "a/b.jpg".to_string(),
            size: 3,
            content_type: Some("image/jpeg".to_string()),
            user_metadata: BTreeMap::from([
                ("x-amz-meta-owner".to_string(), "ada".to_string()),
                ("cache-control".to_string(), "max-age=60".to_string()),
                ("content-encoding".to_string(), "gzip".to_string()),
                ("x-internal-secret".to_string(), "dropped".to_string()),
            ]),
            tags: "k=v".to_string(),
            expected_md5_hex: Some("0".repeat(32)),
        }
    }

    #[test]
    fn the_put_context_maps_recorded_metadata_onto_the_request_shape() {
        let ctx = put_context(&write());
        assert_eq!((ctx.bucket.as_str(), ctx.key.as_str(), ctx.size), ("photos", "a/b.jpg", Some(3)));
        assert_eq!(ctx.content_headers.get("content-type").map(String::as_str), Some("image/jpeg"));
        assert_eq!(ctx.content_headers.get("cache-control").map(String::as_str), Some("max-age=60"));
        assert_eq!(ctx.content_headers.get("content-encoding").map(String::as_str), Some("gzip"));
        assert_eq!(
            ctx.user_metadata.len(),
            1,
            "only x-amz-meta-* entries are user metadata, without their prefix"
        );
        assert_eq!(ctx.user_metadata.get("owner").map(String::as_str), Some("ada"));
        assert_eq!(ctx.tags.as_deref(), Some("k=v"));
        assert_eq!(ctx.expected_md5_hex, Some("0".repeat(32)));
        assert!(!ctx.if_absent && !ctx.emit_events && ctx.preserve_etag.is_none());
        assert!(ctx.internal_metadata.is_empty(), "no provenance or replication state is carried over");
    }

    #[test]
    fn empty_tags_and_content_type_are_left_unset() {
        let mut bare = write();
        bare.tags = String::new();
        bare.content_type = None;
        let ctx = put_context(&bare);
        assert!(ctx.tags.is_none());
        assert!(!ctx.content_headers.contains_key("content-type"));
    }

    #[tokio::test]
    async fn the_body_stream_delivers_every_byte_and_surfaces_a_read_failure() {
        let payload = vec![7u8; BODY_CHUNK_BYTES * 2 + 5];
        let mut stream = body_stream(Box::new(io::Cursor::new(payload.clone())));
        let mut received = Vec::new();
        while let Some(chunk) = stream.next().await {
            received.extend_from_slice(&chunk.expect("chunk"));
        }
        assert_eq!(received, payload);

        struct Broken;
        impl tokio::io::AsyncRead for Broken {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Err(io::Error::other("drive went away")))
            }
        }
        let mut failing = body_stream(Box::new(Broken));
        assert!(failing.next().await.expect("an item").is_err(), "the failure reaches the put path");
        assert!(failing.next().await.is_none(), "the stream ends after the failure");
    }
}
