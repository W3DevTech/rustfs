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

//! Content upload: one multipart request for small files, a resumable session for large ones.
//!
//! A resumable upload buffers at most one chunk. Progress is acknowledged by the server's
//! `Range` header, so after any transient failure the committed offset is queried and only
//! the unacknowledged tail of the buffered chunk is resent.
//!
//! Creating is not idempotent: if a create's response is lost, the retry can leave a duplicate.
//! Callers that need exactly-one semantics look the file up by property afterwards.

use crate::client::DriveClient;
use crate::error::DriveError;
use crate::types::{DriveFile, FILE_FIELDS, FileMetadata};
use bytes::{Buf, Bytes, BytesMut};
use rand::RngExt as _;
use reqwest::header::{CONTENT_RANGE, CONTENT_TYPE, HeaderMap, LOCATION, RANGE};
use reqwest::{Method, Response, Url};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt};

const DEFAULT_MIME_TYPE: &str = "application/octet-stream";
const JSON_CONTENT_TYPE: &str = "application/json; charset=UTF-8";

#[derive(Clone, Copy)]
enum Target<'a> {
    Create { parent_id: &'a str, name: &'a str },
    Update { file_id: &'a str },
}

impl Target<'_> {
    fn method(&self) -> Method {
        match self {
            Self::Create { .. } => Method::POST,
            Self::Update { .. } => Method::PATCH,
        }
    }

    fn op(&self) -> &'static str {
        match self {
            Self::Create { .. } => "upload",
            Self::Update { .. } => "update_content",
        }
    }

    fn segments(&self) -> Vec<&str> {
        match self {
            Self::Create { .. } => vec!["upload", "drive", "v3", "files"],
            Self::Update { file_id } => vec!["upload", "drive", "v3", "files", file_id],
        }
    }

    fn metadata_json(&self, meta: &FileMetadata) -> Value {
        let mut body = Map::new();
        match self {
            Self::Create { parent_id, name } => {
                body.insert("name".into(), json!(name));
                body.insert("parents".into(), json!([parent_id]));
                body.insert("mimeType".into(), json!(meta.mime_type.as_deref().unwrap_or(DEFAULT_MIME_TYPE)));
            }
            Self::Update { .. } => {
                if let Some(mime) = &meta.mime_type {
                    body.insert("mimeType".into(), json!(mime));
                }
            }
        }
        if !meta.app_properties.is_empty() {
            body.insert("appProperties".into(), json!(meta.app_properties));
        }
        if !meta.properties.is_empty() {
            body.insert("properties".into(), json!(meta.properties));
        }
        if let Some(description) = &meta.description {
            body.insert("description".into(), json!(description));
        }
        if let Some(modified) = &meta.modified_time {
            body.insert("modifiedTime".into(), json!(modified));
        }
        Value::Object(body)
    }
}

impl DriveClient {
    /// Create a file under `parent_id` from exactly `size` bytes of `reader`.
    pub async fn upload<R>(
        &self,
        parent_id: &str,
        name: &str,
        size: u64,
        reader: R,
        meta: &FileMetadata,
    ) -> Result<DriveFile, DriveError>
    where
        R: AsyncRead + Unpin + Send,
    {
        self.upload_to(Target::Create { parent_id, name }, size, reader, meta).await
    }

    /// Replace the content of an existing file (keeps the Shared Drive item count flat on overwrite).
    pub async fn update_content<R>(
        &self,
        file_id: &str,
        size: u64,
        reader: R,
        meta: &FileMetadata,
    ) -> Result<DriveFile, DriveError>
    where
        R: AsyncRead + Unpin + Send,
    {
        self.upload_to(Target::Update { file_id }, size, reader, meta).await
    }

    async fn upload_to<R>(
        &self,
        target: Target<'_>,
        size: u64,
        mut reader: R,
        meta: &FileMetadata,
    ) -> Result<DriveFile, DriveError>
    where
        R: AsyncRead + Unpin + Send,
    {
        meta.validate()?;
        if size == 0 || size <= self.options().simple_upload_max_bytes {
            self.upload_simple(target, size, &mut reader, meta).await
        } else {
            self.upload_resumable(target, size, &mut reader, meta).await
        }
    }

    async fn upload_simple<R>(
        &self,
        target: Target<'_>,
        size: u64,
        reader: &mut R,
        meta: &FileMetadata,
    ) -> Result<DriveFile, DriveError>
    where
        R: AsyncRead + Unpin + Send,
    {
        let mut content = BytesMut::new();
        fill_to(reader, &mut content, to_usize(size)?).await?;
        let boundary = format!("rustfs-gdrive-{:032x}", rand::rng().random::<u128>());
        let mime = meta.mime_type.as_deref().unwrap_or(DEFAULT_MIME_TYPE);
        let body = multipart_related(&boundary, &target.metadata_json(meta), mime, &content);
        let content_type = format!("multipart/related; boundary={boundary}");
        let url = self.url(&target.segments(), &[("uploadType", "multipart"), ("fields", FILE_FIELDS)]);
        let http = self.http().clone();
        let timeout = self.options().request_timeout;
        let method = target.method();
        let response = self
            .send(target.op(), false, move || {
                http.request(method.clone(), url.clone())
                    .timeout(timeout)
                    .header(CONTENT_TYPE, content_type.as_str())
                    .body(body.clone())
            })
            .await?;
        self.json(response).await
    }

    async fn upload_resumable<R>(
        &self,
        target: Target<'_>,
        size: u64,
        reader: &mut R,
        meta: &FileMetadata,
    ) -> Result<DriveFile, DriveError>
    where
        R: AsyncRead + Unpin + Send,
    {
        let op = target.op();
        let session = self.start_session(target, size, meta).await?;
        let max_retries = self.options().max_retries;
        let chunk_bytes = self.options().resumable_chunk_bytes;
        let timeout = self.options().request_timeout;
        // `pending` holds the bytes from `acked` onward that were read but not yet acknowledged.
        let mut acked = 0u64;
        let mut pending = Bytes::new();
        let mut failures = 0u32;
        loop {
            let want = to_usize(chunk_bytes.min(size - acked))?;
            if pending.len() < want {
                let mut refill = BytesMut::from(&pending[..]);
                fill_to(reader, &mut refill, want).await?;
                pending = refill.freeze();
            }
            let end = acked + to_u64(pending.len())?;
            let range = format!("bytes {acked}-{}/{size}", end - 1);
            let chunk = pending.clone();
            let http = self.http().clone();
            let url = session.clone();
            let step = self
                .attempt(op, true, move || {
                    http.put(url.clone())
                        .timeout(timeout)
                        .header(CONTENT_RANGE, range.as_str())
                        .body(chunk.clone())
                })
                .await;
            let committed = match step {
                Ok(response) if response.status().as_u16() == 308 => committed_offset(response.headers())?,
                Ok(response) => return self.finish_upload(response, end, size).await,
                Err(err) if err.is_retryable() => {
                    failures += 1;
                    if failures > max_retries {
                        return Err(err);
                    }
                    self.backoff(op, failures - 1, &err).await;
                    match self.session_status(&session, size).await? {
                        SessionStatus::Complete(file) => return Ok(*file),
                        SessionStatus::Committed(offset) => offset,
                    }
                }
                Err(err) => return Err(err),
            };
            if committed < acked || committed > end {
                return Err(DriveError::Decode(format!(
                    "server committed offset {committed} outside sent range {acked}..{end}"
                )));
            }
            if committed > acked {
                failures = 0;
                pending.advance(to_usize(committed - acked)?);
                acked = committed;
            }
            if acked >= size {
                return Err(DriveError::Decode("server did not finalize a fully received upload".to_string()));
            }
        }
    }

    async fn start_session(&self, target: Target<'_>, size: u64, meta: &FileMetadata) -> Result<Url, DriveError> {
        let mime = meta.mime_type.clone().unwrap_or_else(|| DEFAULT_MIME_TYPE.to_string());
        let metadata = Bytes::from(target.metadata_json(meta).to_string());
        let url = self.url(&target.segments(), &[("uploadType", "resumable"), ("fields", FILE_FIELDS)]);
        let http = self.http().clone();
        let timeout = self.options().request_timeout;
        let method = target.method();
        let response = self
            .send(target.op(), false, move || {
                http.request(method.clone(), url.clone())
                    .timeout(timeout)
                    .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
                    .header("X-Upload-Content-Type", mime.as_str())
                    .header("X-Upload-Content-Length", size)
                    .body(metadata.clone())
            })
            .await?;
        let location = response
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| DriveError::Decode("resumable session response has no Location".to_string()))?;
        Url::parse(location).map_err(|_| DriveError::Decode("resumable session Location is not a URL".to_string()))
    }

    /// Ask the server how many bytes it holds for the session.
    async fn session_status(&self, session: &Url, size: u64) -> Result<SessionStatus, DriveError> {
        let http = self.http().clone();
        let url = session.clone();
        let timeout = self.options().request_timeout;
        let range = format!("bytes */{size}");
        let response = self
            .send("upload_status", true, move || {
                http.put(url.clone())
                    .timeout(timeout)
                    .header(CONTENT_RANGE, range.as_str())
                    .body(Bytes::new())
            })
            .await?;
        if response.status().as_u16() == 308 {
            return Ok(SessionStatus::Committed(committed_offset(response.headers())?));
        }
        Ok(SessionStatus::Complete(Box::new(self.finish_upload(response, size, size).await?)))
    }

    async fn finish_upload(&self, response: Response, sent_end: u64, size: u64) -> Result<DriveFile, DriveError> {
        if sent_end != size {
            return Err(DriveError::Decode("server finalized an upload before all bytes were sent".to_string()));
        }
        self.json(response).await
    }
}

enum SessionStatus {
    Committed(u64),
    Complete(Box<DriveFile>),
}

/// Bytes the server holds, from `Range: bytes=0-N`; no header means none.
fn committed_offset(headers: &HeaderMap) -> Result<u64, DriveError> {
    let Some(value) = headers.get(RANGE) else {
        return Ok(0);
    };
    value
        .to_str()
        .ok()
        .and_then(|text| text.strip_prefix("bytes=0-"))
        .and_then(|last| last.trim().parse::<u64>().ok())
        .and_then(|last| last.checked_add(1))
        .ok_or_else(|| DriveError::Decode("upload Range header is malformed".to_string()))
}

/// Read from `reader` until `buf` holds `want` bytes.
async fn fill_to<R>(reader: &mut R, buf: &mut BytesMut, want: usize) -> Result<(), DriveError>
where
    R: AsyncRead + Unpin + Send,
{
    while buf.len() < want {
        let remaining = to_u64(want - buf.len())?;
        let read = (&mut *reader).take(remaining).read_buf(buf).await?;
        if read == 0 {
            return Err(DriveError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "source ended before the declared size",
            )));
        }
    }
    Ok(())
}

fn multipart_related(boundary: &str, metadata: &Value, mime: &str, content: &[u8]) -> Bytes {
    let mut body = BytesMut::with_capacity(content.len() + 512);
    body.extend_from_slice(format!("--{boundary}\r\nContent-Type: {JSON_CONTENT_TYPE}\r\n\r\n{metadata}\r\n").as_bytes());
    body.extend_from_slice(format!("--{boundary}\r\nContent-Type: {mime}\r\n\r\n").as_bytes());
    body.extend_from_slice(content);
    body.extend_from_slice(format!("\r\n--{boundary}--").as_bytes());
    body.freeze()
}

fn to_usize(value: u64) -> Result<usize, DriveError> {
    usize::try_from(value).map_err(|_| DriveError::InvalidRequest("size exceeds addressable memory".to_string()))
}

fn to_u64(value: usize) -> Result<u64, DriveError> {
    u64::try_from(value).map_err(|_| DriveError::InvalidRequest("size exceeds u64".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_offset_parses_range_and_defaults_to_zero() {
        let mut headers = HeaderMap::new();
        assert_eq!(committed_offset(&headers).expect("no header means nothing committed"), 0);
        headers.insert(RANGE, "bytes=0-262143".parse().expect("header value"));
        assert_eq!(committed_offset(&headers).expect("range"), 262_144);
        headers.insert(RANGE, "bytes=5-9".parse().expect("header value"));
        assert!(committed_offset(&headers).is_err(), "a range not starting at 0 is a protocol error");
    }

    #[test]
    fn multipart_body_has_two_parts_and_closing_boundary() {
        let body = multipart_related("B", &json!({"name": "n"}), "text/plain", b"hello");
        let text = String::from_utf8(body.to_vec()).expect("utf-8 body");
        assert!(text.starts_with("--B\r\nContent-Type: application/json"));
        assert!(text.contains("\r\n--B\r\nContent-Type: text/plain\r\n\r\nhello\r\n--B--"));
    }

    #[tokio::test]
    async fn fill_to_reports_short_source() {
        let mut reader: &[u8] = b"abc";
        let mut buf = BytesMut::new();
        let err = fill_to(&mut reader, &mut buf, 5)
            .await
            .expect_err("source shorter than declared");
        assert!(matches!(err, DriveError::Io(ref io) if io.kind() == std::io::ErrorKind::UnexpectedEof));
    }

    #[tokio::test]
    async fn fill_to_keeps_existing_prefix_and_stops_at_want() {
        let mut reader: &[u8] = b"cdefgh";
        let mut buf = BytesMut::from(&b"ab"[..]);
        fill_to(&mut reader, &mut buf, 5).await.expect("fill");
        assert_eq!(&buf[..], b"abcde");
        assert_eq!(reader, b"fgh", "bytes beyond the requested size stay unread");
    }
}
