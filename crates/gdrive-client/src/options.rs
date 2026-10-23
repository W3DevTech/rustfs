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

use crate::error::DriveError;
use std::time::Duration;

/// Resumable-upload chunks must be a multiple of this size (Drive requirement).
pub const CHUNK_GRANULARITY: u64 = 256 * 1024;

/// Client behavior knobs. Defaults suit production; tests shrink the timings and thresholds.
#[derive(Debug, Clone)]
pub struct DriveClientOptions {
    /// Scheme and host of the Drive API, without a trailing path.
    pub api_base: String,
    /// Shared Drive to scope listings to (`corpora=drive`); `None` searches all drives.
    pub shared_drive_id: Option<String>,
    /// Retries after the first attempt for retryable errors.
    pub max_retries: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
    pub connect_timeout: Duration,
    /// Bounds each non-streaming request and the gap between reads of a download.
    pub request_timeout: Duration,
    /// Files up to this size use a single multipart request; larger files use a resumable session.
    pub simple_upload_max_bytes: u64,
    /// Resumable chunk size; must be a non-zero multiple of [`CHUNK_GRANULARITY`].
    pub resumable_chunk_bytes: u64,
    /// Client-side request pacing; `None` disables it.
    pub max_requests_per_second: Option<u32>,
    /// Ignore proxy environment variables (loopback test servers).
    pub disable_proxy: bool,
}

impl Default for DriveClientOptions {
    fn default() -> Self {
        Self {
            api_base: "https://www.googleapis.com".to_string(),
            shared_drive_id: None,
            max_retries: 5,
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(32),
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(120),
            simple_upload_max_bytes: 5 * 1024 * 1024,
            resumable_chunk_bytes: 8 * 1024 * 1024,
            max_requests_per_second: Some(10),
            disable_proxy: false,
        }
    }
}

impl DriveClientOptions {
    pub(crate) fn validate(&self) -> Result<(), DriveError> {
        if self.resumable_chunk_bytes == 0 || !self.resumable_chunk_bytes.is_multiple_of(CHUNK_GRANULARITY) {
            return Err(DriveError::InvalidRequest(format!(
                "resumable chunk size must be a non-zero multiple of {CHUNK_GRANULARITY} bytes"
            )));
        }
        if self.max_requests_per_second == Some(0) {
            return Err(DriveError::InvalidRequest("max_requests_per_second must be positive".to_string()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        DriveClientOptions::default().validate().expect("default options");
    }

    #[test]
    fn chunk_size_must_be_multiple_of_256k() {
        for bad in [0, 1, CHUNK_GRANULARITY + 1] {
            let options = DriveClientOptions {
                resumable_chunk_bytes: bad,
                ..DriveClientOptions::default()
            };
            assert!(options.validate().is_err(), "chunk size {bad} must be rejected");
        }
    }
}
