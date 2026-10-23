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

//! Error classes for Drive calls.
//!
//! Messages never carry credentials: authentication failures use fixed text and
//! server-provided messages are truncated and stripped of control characters.

use serde::Deserialize;
use std::time::Duration;

/// Longest server-provided message kept in an error.
const MAX_MESSAGE_CHARS: usize = 200;

/// Failure of a Drive call, grouped by the action a caller takes.
#[derive(Debug, thiserror::Error)]
pub enum DriveError {
    /// Credentials are unusable, the token was rejected, or the principal lacks permission.
    #[error("drive authentication failed: {0}")]
    Auth(String),
    /// The file, folder, or upload session does not exist (an expired upload session also lands here).
    #[error("drive resource not found")]
    NotFound,
    /// Per-user or per-project request rate exceeded (HTTP 429 or 403 `*RateLimitExceeded`).
    #[error("drive rate limit exceeded")]
    RateLimited { retry_after: Option<Duration> },
    /// The daily upload or request quota is exhausted; retrying before the window rolls cannot succeed.
    #[error("drive daily upload limit reached")]
    DailyUploadLimit,
    /// The Shared Drive item cap (`teamDriveFileLimitExceeded`) is reached; not retryable.
    #[error("drive item limit reached")]
    ItemLimit,
    /// The principal has no storage quota (`storageQuotaExceeded`); not retryable.
    #[error("drive storage quota exceeded")]
    StorageQuota,
    /// Server-side failure (5xx, 408) that may succeed on retry.
    #[error("drive transient failure (status {0})")]
    Transient(u16),
    /// The request is malformed or violates a Drive constraint; not retryable.
    #[error("drive rejected the request: {0}")]
    InvalidRequest(String),
    /// Transport or local I/O failure, including truncated bodies and reader errors.
    #[error("drive i/o error")]
    Io(#[source] std::io::Error),
    /// A response could not be parsed or violated the protocol.
    #[error("drive response could not be decoded: {0}")]
    Decode(String),
}

impl DriveError {
    /// Whether repeating the same request may succeed without caller intervention.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::RateLimited { .. } | Self::Transient(_) | Self::Io(_))
    }

    /// Stable low-cardinality label for metrics.
    pub fn class(&self) -> &'static str {
        match self {
            Self::Auth(_) => "auth",
            Self::NotFound => "not_found",
            Self::RateLimited { .. } => "rate_limited",
            Self::DailyUploadLimit => "daily_upload_limit",
            Self::ItemLimit => "item_limit",
            Self::StorageQuota => "storage_quota",
            Self::Transient(_) => "transient",
            Self::InvalidRequest(_) => "invalid_request",
            Self::Io(_) => "io",
            Self::Decode(_) => "decode",
        }
    }

    pub(crate) fn auth_static(reason: &'static str) -> Self {
        Self::Auth(reason.to_string())
    }

    /// Classify a non-success HTTP response from its status, `Retry-After`, and error body.
    pub(crate) fn from_response(status: u16, retry_after: Option<Duration>, body: &[u8]) -> Self {
        let parsed = parse_error_body(body);
        let reason = parsed.reason.as_deref().unwrap_or("");
        match status {
            401 => return Self::auth_static("access token rejected"),
            404 => return Self::NotFound,
            429 => return Self::RateLimited { retry_after },
            408 | 500..=599 => return Self::Transient(status),
            _ => {}
        }
        if status == 403 {
            return match reason {
                "rateLimitExceeded" | "userRateLimitExceeded" | "sharingRateLimitExceeded" => Self::RateLimited { retry_after },
                "dailyLimitExceeded" | "uploadLimitExceeded" => Self::DailyUploadLimit,
                "teamDriveFileLimitExceeded" => Self::ItemLimit,
                "storageQuotaExceeded" => Self::StorageQuota,
                _ => Self::Auth(describe(status, &parsed)),
            };
        }
        Self::InvalidRequest(describe(status, &parsed))
    }
}

impl From<std::io::Error> for DriveError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

#[derive(Default)]
struct ParsedError {
    reason: Option<String>,
    message: Option<String>,
}

fn describe(status: u16, parsed: &ParsedError) -> String {
    let reason = parsed.reason.as_deref().unwrap_or("unknown");
    match parsed.message.as_deref() {
        Some(message) => format!("status {status}, reason {reason}: {message}"),
        None => format!("status {status}, reason {reason}"),
    }
}

#[derive(Deserialize)]
struct ErrorEnvelope {
    error: ErrorBody,
}

#[derive(Deserialize)]
struct ErrorBody {
    message: Option<String>,
    #[serde(default)]
    errors: Vec<ErrorItem>,
    #[serde(default)]
    details: Vec<ErrorDetail>,
}

#[derive(Deserialize)]
struct ErrorItem {
    reason: Option<String>,
}

#[derive(Deserialize)]
struct ErrorDetail {
    reason: Option<String>,
}

fn parse_error_body(body: &[u8]) -> ParsedError {
    let Ok(envelope) = serde_json::from_slice::<ErrorEnvelope>(body) else {
        return ParsedError::default();
    };
    let body = envelope.error;
    let reason = body
        .errors
        .into_iter()
        .filter_map(|item| item.reason)
        .chain(body.details.into_iter().filter_map(|detail| detail.reason))
        .next();
    ParsedError {
        reason: reason.map(|r| sanitize(&r)),
        message: body.message.map(|m| sanitize(&m)),
    }
}

fn sanitize(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).take(MAX_MESSAGE_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(status: u16, reason: &str) -> Vec<u8> {
        format!(r#"{{"error":{{"code":{status},"message":"m","errors":[{{"reason":"{reason}"}}]}}}}"#).into_bytes()
    }

    #[test]
    fn classifies_documented_reasons() {
        let cases: [(u16, &str, &str); 9] = [
            (403, "userRateLimitExceeded", "rate_limited"),
            (403, "rateLimitExceeded", "rate_limited"),
            (403, "dailyLimitExceeded", "daily_upload_limit"),
            (403, "teamDriveFileLimitExceeded", "item_limit"),
            (403, "storageQuotaExceeded", "storage_quota"),
            (403, "insufficientFilePermissions", "auth"),
            (400, "teamDriveHierarchyTooDeep", "invalid_request"),
            (404, "notFound", "not_found"),
            (503, "backendError", "transient"),
        ];
        for (status, reason, class) in cases {
            let err = DriveError::from_response(status, None, &body(status, reason));
            assert_eq!(err.class(), class, "status {status} reason {reason}");
        }
    }

    #[test]
    fn retryability_matches_error_class() {
        let retryable = [
            DriveError::RateLimited { retry_after: None },
            DriveError::Transient(503),
            DriveError::Io(std::io::Error::other("reset")),
        ];
        for err in retryable {
            assert!(err.is_retryable(), "{err} must be retryable");
        }
        let terminal = [
            DriveError::Auth(String::new()),
            DriveError::NotFound,
            DriveError::DailyUploadLimit,
            DriveError::ItemLimit,
            DriveError::StorageQuota,
            DriveError::InvalidRequest(String::new()),
            DriveError::Decode(String::new()),
        ];
        for err in terminal {
            assert!(!err.is_retryable(), "{err} must not be retryable");
        }
    }

    #[test]
    fn rate_limit_status_keeps_retry_after() {
        let err = DriveError::from_response(429, Some(Duration::from_secs(7)), b"");
        assert!(matches!(err, DriveError::RateLimited { retry_after: Some(d) } if d == Duration::from_secs(7)));
    }

    #[test]
    fn unparseable_body_still_classifies_by_status() {
        assert!(matches!(DriveError::from_response(500, None, b"<html>"), DriveError::Transient(500)));
        assert!(matches!(DriveError::from_response(400, None, b"<html>"), DriveError::InvalidRequest(_)));
    }

    #[test]
    fn server_message_is_truncated_and_stripped() {
        let long = "x".repeat(1000);
        let raw = format!(r#"{{"error":{{"message":"a\u0007{long}","errors":[{{"reason":"bad"}}]}}}}"#);
        let DriveError::InvalidRequest(text) = DriveError::from_response(400, None, raw.as_bytes()) else {
            panic!("expected InvalidRequest");
        };
        assert!(!text.contains('\u{7}'));
        assert!(text.len() < 400, "message must be bounded, got {}", text.len());
    }
}
