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

//! Request core (auth, pacing, retry) and the metadata/file-management calls.
//! Content transfer lives in `upload` and `download`.

use crate::auth::{ServiceAccountTokens, TokenProvider};
use crate::error::DriveError;
use crate::options::DriveClientOptions;
use crate::query;
use crate::types::{DriveFile, FILE_FIELDS, FOLDER_MIME_TYPE, FilePage, PropertyUpdate};
use bytes::Bytes;
use rand::RngExt as _;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use reqwest::{Method, RequestBuilder, Response, Url};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, warn};

const EVENT_GDRIVE_CLIENT_RETRY: &str = "gdrive_client_retry";
const LOG_COMPONENT_GDRIVE_CLIENT: &str = "gdrive_client";
const LOG_SUBSYSTEM_GDRIVE: &str = "gdrive";

/// Drive file ID of a folder.
pub type FolderId = String;

/// Longest error body read from a failed response.
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
/// Longest JSON success body accepted; a 1000-entry listing page is well below this.
const MAX_JSON_BODY_BYTES: usize = 16 * 1024 * 1024;
const LIST_PAGE_SIZE: &str = "1000";
const JSON_CONTENT_TYPE: &str = "application/json; charset=UTF-8";

struct RateLimiter {
    interval: Duration,
    next_slot: tokio::sync::Mutex<Instant>,
}

impl RateLimiter {
    fn new(per_second: u32) -> Self {
        Self {
            interval: Duration::from_secs(1) / per_second.max(1),
            next_slot: tokio::sync::Mutex::new(Instant::now()),
        }
    }

    async fn acquire(&self) {
        let slot = {
            let mut next = self.next_slot.lock().await;
            let slot = (*next).max(Instant::now());
            *next = slot + self.interval;
            slot
        };
        tokio::time::sleep_until(slot).await;
    }
}

struct Inner {
    http: reqwest::Client,
    auth: Arc<dyn TokenProvider>,
    options: DriveClientOptions,
    base: Url,
    limiter: Option<RateLimiter>,
}

#[cfg(feature = "e2e-test-hooks")]
mod e2e_hooks {
    use crate::options::DriveClientOptions;

    /// Base URL of a fake Drive the E2E server talks to instead of Google.
    pub(super) const API_BASE_ENV: &str = "RUSTFS_E2E_GDRIVE_API_BASE";

    /// Point `options` at `api_base` (loopback fake): proxies are ignored and retries are quick.
    pub(super) fn with_api_base_override(mut options: DriveClientOptions, api_base: Option<String>) -> DriveClientOptions {
        if let Some(api_base) = api_base.filter(|base| !base.is_empty()) {
            options.api_base = api_base;
            options.disable_proxy = true;
            options.base_backoff = options.base_backoff.min(std::time::Duration::from_millis(50));
            options.max_backoff = options.max_backoff.min(std::time::Duration::from_secs(1));
        }
        options
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn an_override_redirects_the_client_and_nothing_else_changes_without_one() {
            let original = DriveClientOptions::default();
            let untouched = with_api_base_override(original.clone(), None);
            assert_eq!(
                (untouched.api_base.as_str(), untouched.disable_proxy),
                (original.api_base.as_str(), false)
            );
            let empty = with_api_base_override(original.clone(), Some(String::new()));
            assert_eq!(empty.api_base, original.api_base);

            let redirected = with_api_base_override(original, Some("http://127.0.0.1:9".to_string()));
            assert_eq!(redirected.api_base, "http://127.0.0.1:9");
            assert!(redirected.disable_proxy);
            assert!(redirected.max_backoff <= std::time::Duration::from_secs(1));
        }
    }
}

/// Shared-handle Drive client; cloning is cheap and clones share pacing state.
#[derive(Clone)]
pub struct DriveClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for DriveClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriveClient")
            .field("api_base", &self.inner.options.api_base)
            .finish_non_exhaustive()
    }
}

impl DriveClient {
    /// Build a client that authenticates as the service account in `service_account_json`.
    pub fn from_service_account_json(service_account_json: &str, options: DriveClientOptions) -> Result<Self, DriveError> {
        Self::with_token_provider(Arc::new(ServiceAccountTokens::from_json(service_account_json)?), options)
    }

    /// Build a client with a caller-supplied token source.
    pub fn with_token_provider(auth: Arc<dyn TokenProvider>, options: DriveClientOptions) -> Result<Self, DriveError> {
        #[cfg(feature = "e2e-test-hooks")]
        let options = e2e_hooks::with_api_base_override(options, std::env::var(e2e_hooks::API_BASE_ENV).ok());
        options.validate()?;
        let base = Url::parse(&options.api_base)
            .ok()
            .filter(|url| !url.cannot_be_a_base() && matches!(url.scheme(), "http" | "https"))
            .ok_or_else(|| DriveError::InvalidRequest("api_base must be an http(s) URL".to_string()))?;
        let mut builder = reqwest::Client::builder()
            .connect_timeout(options.connect_timeout)
            .read_timeout(options.request_timeout);
        if options.disable_proxy {
            builder = builder.no_proxy();
        }
        let http = builder
            .build()
            .map_err(|err| DriveError::InvalidRequest(format!("http client could not be built: {}", err.without_url())))?;
        let limiter = options.max_requests_per_second.map(RateLimiter::new);
        Ok(Self {
            inner: Arc::new(Inner {
                http,
                auth,
                options,
                base,
                limiter,
            }),
        })
    }

    pub fn options(&self) -> &DriveClientOptions {
        &self.inner.options
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.inner.http
    }

    /// `<api_base>/<segments...>` with `supportsAllDrives=true` and the given extra query pairs.
    pub(crate) fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> Url {
        let mut url = self.inner.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend(segments);
        }
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("supportsAllDrives", "true");
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        url
    }

    /// Send once (refreshing the token once on 401), classifying failures.
    ///
    /// `accept_resume` also treats HTTP 308 (upload `Resume Incomplete`) as success.
    pub(crate) async fn attempt<F>(&self, op: &'static str, accept_resume: bool, build: F) -> Result<Response, DriveError>
    where
        F: Fn() -> RequestBuilder,
    {
        let result = self.attempt_inner(accept_resume, &build).await;
        let outcome = match &result {
            Ok(_) => "ok",
            Err(err) => err.class(),
        };
        metrics::counter!("rustfs_gdrive_client_requests_total", "op" => op, "outcome" => outcome).increment(1);
        result
    }

    async fn attempt_inner<F>(&self, accept_resume: bool, build: &F) -> Result<Response, DriveError>
    where
        F: Fn() -> RequestBuilder,
    {
        let mut refreshed = false;
        loop {
            if let Some(limiter) = &self.inner.limiter {
                limiter.acquire().await;
            }
            let authorization = self.inner.auth.authorization(refreshed).await?;
            let response = build()
                .header(AUTHORIZATION, authorization)
                .send()
                .await
                .map_err(transport_error)?;
            let status = response.status();
            if status.is_success() || (accept_resume && status.as_u16() == 308) {
                return Ok(response);
            }
            let retry_after = parse_retry_after(response.headers());
            let body = read_limited(response, MAX_ERROR_BODY_BYTES).await.unwrap_or_default();
            if status.as_u16() == 401 && !refreshed {
                refreshed = true;
                continue;
            }
            return Err(DriveError::from_response(status.as_u16(), retry_after, &body));
        }
    }

    /// `attempt` with exponential backoff and jitter for retryable errors.
    pub(crate) async fn send<F>(&self, op: &'static str, accept_resume: bool, build: F) -> Result<Response, DriveError>
    where
        F: Fn() -> RequestBuilder,
    {
        let mut retries = 0u32;
        loop {
            match self.attempt(op, accept_resume, &build).await {
                Ok(response) => return Ok(response),
                Err(err) if err.is_retryable() && retries < self.inner.options.max_retries => {
                    self.backoff(op, retries, &err).await;
                    retries += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Sleep before retry number `retries + 1`.
    pub(crate) async fn backoff(&self, op: &'static str, retries: u32, err: &DriveError) {
        let options = &self.inner.options;
        let mut delay = backoff_delay(options.base_backoff, options.max_backoff, retries);
        if let DriveError::RateLimited { retry_after: Some(hint) } = err {
            delay = delay.max((*hint).min(options.max_backoff));
        }
        metrics::counter!("rustfs_gdrive_client_retries_total", "op" => op, "class" => err.class()).increment(1);
        warn!(
            event = EVENT_GDRIVE_CLIENT_RETRY,
            component = LOG_COMPONENT_GDRIVE_CLIENT,
            subsystem = LOG_SUBSYSTEM_GDRIVE,
            op,
            class = err.class(),
            attempt = retries + 1,
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "drive request will be retried"
        );
        tokio::time::sleep(delay).await;
    }

    pub(crate) async fn json<T: DeserializeOwned>(&self, response: Response) -> Result<T, DriveError> {
        let body = read_limited(response, MAX_JSON_BODY_BYTES).await?;
        serde_json::from_slice(&body).map_err(|err| DriveError::Decode(err.to_string()))
    }

    fn json_request(&self, method: Method, url: Url, body: &Value) -> impl Fn() -> RequestBuilder + use<> {
        let http = self.inner.http.clone();
        let timeout = self.inner.options.request_timeout;
        let payload = Bytes::from(body.to_string());
        move || {
            http.request(method.clone(), url.clone())
                .timeout(timeout)
                .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
                .body(payload.clone())
        }
    }

    async fn file_call(&self, op: &'static str, method: Method, url: Url, body: &Value) -> Result<DriveFile, DriveError> {
        let response = self.send(op, false, self.json_request(method, url, body)).await?;
        self.json(response).await
    }

    /// Metadata of one file or folder.
    pub async fn get(&self, file_id: &str) -> Result<DriveFile, DriveError> {
        let url = self.url(&["drive", "v3", "files", file_id], &[("fields", FILE_FIELDS)]);
        let http = self.inner.http.clone();
        let timeout = self.inner.options.request_timeout;
        let response = self
            .send("get", false, move || http.get(url.clone()).timeout(timeout))
            .await?;
        self.json(response).await
    }

    /// One page of non-trashed children of `parent_id`.
    pub async fn list_children(&self, parent_id: &str, page_token: Option<&str>) -> Result<FilePage, DriveError> {
        let q = format!("{} and trashed = false", query::in_parent(parent_id));
        self.list_page(&q, page_token, None).await
    }

    /// Non-trashed children of `parent_id` whose `appProperties[key] == value`.
    pub async fn find_by_property(&self, parent_id: &str, key: &str, value: &str) -> Result<Vec<DriveFile>, DriveError> {
        let q = format!(
            "{} and {} and trashed = false",
            query::in_parent(parent_id),
            query::app_property_equals(key, value)
        );
        self.list_all(&q, None).await
    }

    /// Non-trashed children of `parent_id` named `name` (names are not unique, so several may match).
    pub async fn find_by_name(&self, parent_id: &str, name: &str) -> Result<Vec<DriveFile>, DriveError> {
        let q = format!("{} and {} and trashed = false", query::in_parent(parent_id), query::name_equals(name));
        self.list_all(&q, None).await
    }

    async fn list_all(&self, q: &str, order_by: Option<&str>) -> Result<Vec<DriveFile>, DriveError> {
        let mut files = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = self.list_page(q, token.as_deref(), order_by).await?;
            files.extend(page.files);
            match page.next_page_token {
                Some(next) if !next.is_empty() => token = Some(next),
                _ => return Ok(files),
            }
        }
    }

    async fn list_page(&self, q: &str, page_token: Option<&str>, order_by: Option<&str>) -> Result<FilePage, DriveError> {
        let fields = format!("nextPageToken,files({FILE_FIELDS})");
        let mut pairs: Vec<(&str, &str)> = vec![
            ("q", q),
            ("pageSize", LIST_PAGE_SIZE),
            ("fields", &fields),
            ("includeItemsFromAllDrives", "true"),
        ];
        match self.inner.options.shared_drive_id.as_deref() {
            Some(drive_id) => {
                pairs.push(("corpora", "drive"));
                pairs.push(("driveId", drive_id));
            }
            None => pairs.push(("corpora", "allDrives")),
        }
        if let Some(order_by) = order_by {
            pairs.push(("orderBy", order_by));
        }
        if let Some(token) = page_token {
            pairs.push(("pageToken", token));
        }
        let url = self.url(&["drive", "v3", "files"], &pairs);
        let http = self.inner.http.clone();
        let timeout = self.inner.options.request_timeout;
        let response = self
            .send("list", false, move || http.get(url.clone()).timeout(timeout))
            .await?;
        self.json(response).await
    }

    /// Return the folder `name` under `parent_id`, creating it when absent.
    ///
    /// Concurrent callers converge on the earliest-created folder; a duplicate this call created is removed.
    pub async fn ensure_folder(&self, parent_id: &str, name: &str) -> Result<FolderId, DriveError> {
        let q = format!(
            "{} and {} and mimeType = {} and trashed = false",
            query::in_parent(parent_id),
            query::name_equals(name),
            query::literal(FOLDER_MIME_TYPE)
        );
        if let Some(existing) = self.list_all(&q, Some("createdTime")).await?.into_iter().next() {
            return Ok(existing.id);
        }
        let body = json!({ "name": name, "mimeType": FOLDER_MIME_TYPE, "parents": [parent_id] });
        let url = self.url(&["drive", "v3", "files"], &[("fields", FILE_FIELDS)]);
        let created = self.file_call("create_folder", Method::POST, url, &body).await?;
        let winner = self
            .list_all(&q, Some("createdTime"))
            .await?
            .into_iter()
            .next()
            .map_or_else(|| created.id.clone(), |file| file.id);
        if winner != created.id {
            // Lost a creation race. Failing to remove our duplicate only leaves an empty folder.
            if let Err(err) = self.delete(&created.id).await {
                debug!(
                    component = LOG_COMPONENT_GDRIVE_CLIENT,
                    subsystem = LOG_SUBSYSTEM_GDRIVE,
                    class = err.class(),
                    "duplicate folder cleanup failed"
                );
            }
        }
        Ok(winner)
    }

    /// Merge custom properties; `None` values remove keys.
    pub async fn update_properties(&self, file_id: &str, update: &PropertyUpdate) -> Result<DriveFile, DriveError> {
        update.validate()?;
        let mut body = Map::new();
        for (field, entries) in [("appProperties", &update.app_properties), ("properties", &update.properties)] {
            if !entries.is_empty() {
                body.insert(field.to_string(), json!(entries));
            }
        }
        let url = self.url(&["drive", "v3", "files", file_id], &[("fields", FILE_FIELDS)]);
        self.file_call("update_properties", Method::PATCH, url, &Value::Object(body))
            .await
    }

    /// Move to the trash (a Shared Drive keeps trashed items recoverable; they still count toward the item cap).
    pub async fn trash(&self, file_id: &str) -> Result<DriveFile, DriveError> {
        let url = self.url(&["drive", "v3", "files", file_id], &[("fields", FILE_FIELDS)]);
        self.file_call("trash", Method::PATCH, url, &json!({ "trashed": true })).await
    }

    /// Permanently delete, bypassing the trash.
    pub async fn delete(&self, file_id: &str) -> Result<(), DriveError> {
        let url = self.url(&["drive", "v3", "files", file_id], &[]);
        let http = self.inner.http.clone();
        let timeout = self.inner.options.request_timeout;
        self.send("delete", false, move || http.delete(url.clone()).timeout(timeout))
            .await?;
        Ok(())
    }

    /// Re-parent a file, optionally renaming it.
    pub async fn move_to(&self, file_id: &str, new_parent_id: &str, new_name: Option<&str>) -> Result<DriveFile, DriveError> {
        let current = self.get(file_id).await?;
        let remove: Vec<&str> = current
            .parents
            .iter()
            .map(String::as_str)
            .filter(|p| *p != new_parent_id)
            .collect();
        let remove = remove.join(",");
        let mut pairs = vec![("fields", FILE_FIELDS), ("addParents", new_parent_id)];
        if !remove.is_empty() {
            pairs.push(("removeParents", &remove));
        }
        let url = self.url(&["drive", "v3", "files", file_id], &pairs);
        let body = match new_name {
            Some(name) => json!({ "name": name }),
            None => json!({}),
        };
        self.file_call("move", Method::PATCH, url, &body).await
    }
}

/// `min(base * 2^retries, max)` plus jitter of up to `base`, bounded by `max`.
fn backoff_delay(base: Duration, max: Duration, retries: u32) -> Duration {
    let exponential = base.saturating_mul(1u32 << retries.min(16));
    let jitter_ms = rand::rng().random_range(0..=u64::try_from(base.as_millis()).unwrap_or(u64::MAX));
    exponential.saturating_add(Duration::from_millis(jitter_ms)).min(max)
}

fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: u64 = headers.get(RETRY_AFTER)?.to_str().ok()?.trim().parse().ok()?;
    Some(Duration::from_secs(seconds))
}

/// Map a transport failure without the URL, which can carry an upload session identifier.
pub(crate) fn transport_error(err: reqwest::Error) -> DriveError {
    let kind = if err.is_timeout() {
        std::io::ErrorKind::TimedOut
    } else {
        std::io::ErrorKind::Other
    };
    DriveError::Io(std::io::Error::new(kind, err.without_url()))
}

/// Read a body, failing with `Decode` when it exceeds `limit`.
pub(crate) async fn read_limited(mut response: Response, limit: usize) -> Result<Vec<u8>, DriveError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(DriveError::Decode(format!("response body exceeds {limit} bytes")));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_is_capped() {
        let base = Duration::from_millis(100);
        let max = Duration::from_secs(2);
        let first = backoff_delay(base, max, 0);
        assert!(first >= base && first <= base * 2, "first delay {first:?}");
        assert_eq!(backoff_delay(base, max, 30), max);
        assert!(backoff_delay(base, max, 3) >= Duration::from_millis(800));
    }

    #[test]
    fn retry_after_header_parses_seconds_only() {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, "7".parse().expect("header value"));
        assert_eq!(parse_retry_after(&headers), Some(Duration::from_secs(7)));
        headers.insert(RETRY_AFTER, "Wed, 21 Oct 2026 07:28:00 GMT".parse().expect("header value"));
        assert_eq!(parse_retry_after(&headers), None);
    }
}
