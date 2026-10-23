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

//! Ranged download as an `AsyncRead`.

use crate::client::DriveClient;
use crate::error::DriveError;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use reqwest::header::RANGE;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::io::StreamReader;

/// Streaming body of a downloaded file.
///
/// Only the initial request is retried. A mid-stream failure, including a body shorter than
/// its declared length, surfaces as an I/O error from `poll_read`; callers resume with a new
/// ranged `download` from the offset they have consumed.
pub struct DriveReader {
    inner: StreamReader<BoxStream<'static, std::io::Result<Bytes>>, Bytes>,
    content_length: Option<u64>,
}

impl DriveReader {
    /// Length of the body the server promised for this response.
    pub fn content_length(&self) -> Option<u64> {
        self.content_length
    }
}

impl std::fmt::Debug for DriveReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriveReader")
            .field("content_length", &self.content_length)
            .finish_non_exhaustive()
    }
}

impl AsyncRead for DriveReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl DriveClient {
    /// Stream a file's content. `range` is `(first_byte, last_byte)` with an inclusive last byte
    /// (HTTP `Range` semantics); `None` for the last byte reads to the end.
    pub async fn download(&self, file_id: &str, range: Option<(u64, Option<u64>)>) -> Result<DriveReader, DriveError> {
        let range_header = match range {
            None => None,
            Some((start, None)) => Some(format!("bytes={start}-")),
            Some((start, Some(end))) if end >= start => Some(format!("bytes={start}-{end}")),
            Some(_) => return Err(DriveError::InvalidRequest("download range end precedes its start".to_string())),
        };
        let url = self.url(&["drive", "v3", "files", file_id], &[("alt", "media")]);
        let http = self.http().clone();
        let header = range_header.clone();
        let response = self
            .send("download", false, move || {
                let request = http.get(url.clone());
                match &header {
                    Some(value) => request.header(RANGE, value.as_str()),
                    None => request,
                }
            })
            .await?;
        // A server that ignores `Range` answers 200 with the whole file; accepting it would hand back wrong bytes.
        let whole_file_ok = matches!(range, None | Some((0, None)));
        match response.status().as_u16() {
            206 => {}
            200 if whole_file_ok => {}
            status => return Err(DriveError::Decode(format!("unexpected download status {status} for the requested range"))),
        }
        let content_length = response.content_length();
        let stream = response
            .bytes_stream()
            .map(|item| item.map_err(|err| std::io::Error::other(err.without_url())))
            .boxed();
        Ok(DriveReader {
            inner: StreamReader::new(stream),
            content_length,
        })
    }
}
