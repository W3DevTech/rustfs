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

//! In-process Drive API fake for tests (feature `test-util`).
//!
//! Implements the subset `DriveClient` uses: metadata get/list/create/update/delete, media
//! download with `Range`, multipart upload, and resumable sessions with chunk, status and
//! finalize semantics. Faults are scripted per operation; every request lands in a journal.
//!
//! Supported `q` clauses (joined by `and`): `'ID' in parents`, `name = '..'`, `mimeType = '..'`,
//! `trashed = true|false`, and `appProperties has { key='..' and value='..' }`. Anything else
//! answers 400 so an unsupported query fails loudly instead of matching nothing.

use crate::auth::StaticToken;
use crate::client::DriveClient;
use crate::error::DriveError;
use crate::options::DriveClientOptions;
use crate::types::FOLDER_MIME_TYPE;
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HOST, LOCATION, RANGE, RETRY_AFTER};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

type Body = BoxBody<Bytes, std::io::Error>;

const MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;
/// Token `FakeDrive::client` authenticates with and the fake accepts until `require_token` changes it.
pub const DEFAULT_TOKEN: &str = "fake-drive-token";

/// Operation a request maps to; faults and the journal use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FakeOp {
    GetMetadata,
    List,
    Download,
    CreateMetadata,
    UpdateMetadata,
    Delete,
    UploadSimple,
    UploadStart,
    UploadChunk,
    UploadStatus,
}

/// What a matching request experiences.
#[derive(Debug, Clone)]
pub enum FaultKind {
    /// Answer with this status and a Drive-style error body carrying `reason`.
    Status { status: u16, reason: &'static str },
    /// Answer 429, optionally with `Retry-After`.
    RateLimited { retry_after_secs: Option<u64> },
    /// `Download` only: send the headers and `after_bytes` of the body, then abort the connection.
    TruncateBody { after_bytes: usize },
    /// `UploadChunk` only: persist the first `accept_bytes` of the chunk, then answer 503.
    InterruptChunk { accept_bytes: usize },
}

/// Scripted failure for `times` requests of `op` (`None` matches every operation), after
/// letting the first `after` matching requests through.
#[derive(Debug, Clone)]
pub struct Fault {
    pub op: Option<FakeOp>,
    pub after: u32,
    pub times: u32,
    pub kind: FaultKind,
}

impl Fault {
    pub fn new(op: FakeOp, times: u32, kind: FaultKind) -> Self {
        Self {
            op: Some(op),
            after: 0,
            times,
            kind,
        }
    }

    /// Let the first `n` matching requests succeed before the fault starts.
    pub fn after(mut self, n: u32) -> Self {
        self.after = n;
        self
    }
}

/// One served request.
#[derive(Debug, Clone)]
pub struct JournalEntry {
    pub method: String,
    pub path: String,
    pub query: String,
    pub op: Option<FakeOp>,
    pub status: u16,
}

/// Snapshot of a stored file.
#[derive(Debug, Clone)]
pub struct FakeFileView {
    pub id: String,
    pub name: String,
    pub mime_type: String,
    pub parents: Vec<String>,
    pub trashed: bool,
    pub properties: BTreeMap<String, String>,
    pub app_properties: BTreeMap<String, String>,
    pub description: Option<String>,
    pub content: Bytes,
}

#[derive(Clone)]
struct StoredFile {
    view: FakeFileView,
    seq: u64,
}

struct Session {
    target: SessionTarget,
    metadata: Value,
    total: u64,
    received: Vec<u8>,
    /// File resource once every byte arrived; later requests on the session replay it.
    completed: Option<Value>,
}

#[derive(Clone)]
enum SessionTarget {
    Create,
    Update(String),
}

#[derive(Default)]
struct State {
    files: BTreeMap<String, StoredFile>,
    sessions: HashMap<String, Session>,
    journal: Vec<JournalEntry>,
    faults: Vec<Fault>,
    next_id: u64,
    next_seq: u64,
    required_token: String,
    /// Accept any bearer token, for callers whose token the test cannot know (a signed service-account JWT).
    accept_any_token: bool,
    item_limit: Option<usize>,
    page_size_cap: Option<usize>,
    /// Assertions received by the OAuth token endpoint, oldest first.
    token_assertions: Vec<String>,
    /// When set, the token endpoint answers with this status and OAuth `error` code.
    token_failure: Option<(u16, String)>,
}

struct Shared {
    state: Mutex<State>,
    addr: SocketAddr,
    drive_id: String,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // A panic in a test handler must not hide later assertions behind a poisoned lock.
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A running fake Drive bound to a loopback port; dropping it stops the server.
pub struct FakeDrive {
    shared: Arc<Shared>,
    task: JoinHandle<()>,
}

impl Drop for FakeDrive {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FakeDrive {
    pub async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let drive_id = "fake-shared-drive".to_string();
        let mut state = State {
            required_token: DEFAULT_TOKEN.to_string(),
            ..State::default()
        };
        state.files.insert(
            drive_id.clone(),
            StoredFile {
                view: FakeFileView {
                    id: drive_id.clone(),
                    name: "Fake Shared Drive".to_string(),
                    mime_type: FOLDER_MIME_TYPE.to_string(),
                    parents: Vec::new(),
                    trashed: false,
                    properties: BTreeMap::new(),
                    app_properties: BTreeMap::new(),
                    description: None,
                    content: Bytes::new(),
                },
                seq: 0,
            },
        );
        let shared = Arc::new(Shared {
            state: Mutex::new(state),
            addr,
            drive_id,
        });
        let serving = shared.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let shared = serving.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let shared = shared.clone();
                        async move { Ok::<_, std::convert::Infallible>(handle(shared, req).await) }
                    });
                    // Connection-level errors are the injected aborts; the client observes them.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Ok(Self { shared, task })
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.shared.addr)
    }

    /// ID of the Shared Drive; it is also the ID of its root folder.
    pub fn drive_id(&self) -> &str {
        &self.shared.drive_id
    }

    /// Options pointing at this fake with millisecond backoff and small upload thresholds.
    pub fn client_options(&self) -> DriveClientOptions {
        DriveClientOptions {
            api_base: self.base_url(),
            shared_drive_id: Some(self.shared.drive_id.clone()),
            max_retries: 4,
            base_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(20),
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            simple_upload_max_bytes: 4 * 1024,
            resumable_chunk_bytes: crate::options::CHUNK_GRANULARITY,
            max_requests_per_second: None,
            disable_proxy: true,
        }
    }

    /// Client authenticating with [`DEFAULT_TOKEN`] and [`Self::client_options`].
    pub fn client(&self) -> Result<DriveClient, DriveError> {
        self.client_with(self.client_options())
    }

    pub fn client_with(&self, options: DriveClientOptions) -> Result<DriveClient, DriveError> {
        DriveClient::with_token_provider(Arc::new(StaticToken::new(DEFAULT_TOKEN)?), options)
    }

    /// OAuth token endpoint of this fake, for a service-account key's `token_uri`. It accepts a
    /// JWT-bearer grant and issues the token Drive calls currently require.
    pub fn token_uri(&self) -> String {
        format!("{}/token", self.base_url())
    }

    /// Assertions the token endpoint received, oldest first.
    pub fn token_assertions(&self) -> Vec<String> {
        self.shared.lock().token_assertions.clone()
    }

    /// Make the token endpoint fail with `status` and OAuth error code `error`; `None` restores it.
    pub fn fail_token_exchange(&self, failure: Option<(u16, &str)>) {
        self.shared.lock().token_failure = failure.map(|(status, error)| (status, error.to_string()));
    }

    /// Reject requests whose bearer token differs from `token` with 401.
    pub fn require_token(&self, token: &str) {
        let mut state = self.shared.lock();
        state.required_token = token.to_string();
        state.accept_any_token = false;
    }

    /// Accept every request that carries some bearer token; a request without one still gets 401.
    pub fn accept_any_token(&self) {
        self.shared.lock().accept_any_token = true;
    }

    pub fn inject(&self, fault: Fault) {
        self.shared.lock().faults.push(fault);
    }

    /// Answer 403 `teamDriveFileLimitExceeded` once this many items (folders included) exist.
    pub fn set_item_limit(&self, limit: Option<usize>) {
        self.shared.lock().item_limit = limit;
    }

    /// Cap list page size below what the client asks for, to exercise pagination.
    pub fn set_page_size_cap(&self, cap: Option<usize>) {
        self.shared.lock().page_size_cap = cap;
    }

    pub fn journal(&self) -> Vec<JournalEntry> {
        self.shared.lock().journal.clone()
    }

    pub fn count(&self, op: FakeOp) -> usize {
        self.shared.lock().journal.iter().filter(|entry| entry.op == Some(op)).count()
    }

    pub fn clear_journal(&self) {
        self.shared.lock().journal.clear();
    }

    pub fn file(&self, id: &str) -> Option<FakeFileView> {
        self.shared.lock().files.get(id).map(|stored| stored.view.clone())
    }

    /// Every stored item except the drive root, in creation order.
    pub fn files(&self) -> Vec<FakeFileView> {
        let state = self.shared.lock();
        let mut all: Vec<&StoredFile> = state.files.values().filter(|f| f.view.id != self.shared.drive_id).collect();
        all.sort_by_key(|f| f.seq);
        all.into_iter().map(|f| f.view.clone()).collect()
    }

    /// Store a file directly, bypassing the HTTP surface and faults.
    pub fn seed_file(&self, parent_id: &str, name: &str, content: &[u8]) -> String {
        let mut state = self.shared.lock();
        let metadata = json!({ "name": name, "parents": [parent_id] });
        insert_file(&mut state, &metadata, Bytes::copy_from_slice(content)).view.id
    }
}

// ---------------------------------------------------------------- request handling

async fn handle(shared: Arc<Shared>, req: Request<Incoming>) -> Response<Body> {
    let (parts, incoming) = req.into_parts();
    let body = match collect_limited(incoming).await {
        Some(body) => body,
        None => return error_response(413, "uploadTooLarge", "request body too large"),
    };
    let path = parts.uri.path().to_string();
    let raw_query = parts.uri.query().unwrap_or("").to_string();
    let query: HashMap<String, String> = Url::parse(&format!("http://fake/?{raw_query}"))
        .map(|url| url.query_pairs().map(|(k, v)| (k.into_owned(), v.into_owned())).collect())
        .unwrap_or_default();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    if parts.method == Method::POST && segments == ["token"] {
        return token_exchange(&shared, &body);
    }
    let op = classify(&parts.method, &segments, &query, &parts.headers);

    let mut response = match op {
        None => error_response(404, "notFound", "unknown route"),
        Some(op) => dispatch(&shared, op, &parts, &segments, &query, body),
    };
    let status = response.status().as_u16();
    shared.lock().journal.push(JournalEntry {
        method: parts.method.to_string(),
        path,
        query: raw_query,
        op,
        status,
    });
    response.headers_mut().remove("transfer-encoding");
    response
}

fn dispatch(
    shared: &Arc<Shared>,
    op: FakeOp,
    parts: &hyper::http::request::Parts,
    segments: &[&str],
    query: &HashMap<String, String>,
    body: Bytes,
) -> Response<Body> {
    let mut state = shared.lock();
    let bearer = parts
        .headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let authorized = if state.accept_any_token {
        bearer.is_some_and(|token| !token.is_empty())
    } else {
        bearer == Some(state.required_token.as_str())
    };
    if !authorized {
        return error_response(401, "authError", "invalid credentials");
    }
    let fault = take_fault(&mut state, op);
    match &fault {
        Some(FaultKind::Status { status, reason }) => return error_response(*status, reason, "injected fault"),
        Some(FaultKind::RateLimited { retry_after_secs }) => {
            let mut response = error_response(429, "rateLimitExceeded", "injected rate limit");
            if let Some(secs) = retry_after_secs
                && let Ok(value) = secs.to_string().parse()
            {
                response.headers_mut().insert(RETRY_AFTER, value);
            }
            return response;
        }
        _ => {}
    }
    let host = parts
        .headers
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| shared.addr.to_string(), str::to_string);
    let id = |index: usize| segments.get(index).copied().unwrap_or("");
    match op {
        FakeOp::GetMetadata => match state.files.get(id(3)) {
            Some(stored) => json_response(200, &file_json(&stored.view)),
            None => not_found(),
        },
        FakeOp::Download => download(&state, id(3), &parts.headers, fault),
        FakeOp::List => list(&state, query),
        FakeOp::CreateMetadata => match serde_json::from_slice::<Value>(&body) {
            Ok(metadata) => match create(&mut state, &metadata, Bytes::new()) {
                Ok(value) => json_response(200, &value),
                Err(reject) => reject.response(),
            },
            Err(_) => error_response(400, "parseError", "invalid JSON"),
        },
        FakeOp::UpdateMetadata => match serde_json::from_slice::<Value>(&body) {
            Ok(patch) => update_metadata(&mut state, id(3), &patch, query),
            Err(_) => error_response(400, "parseError", "invalid JSON"),
        },
        FakeOp::Delete => match state.files.remove(id(3)) {
            Some(_) => empty_response(204),
            None => not_found(),
        },
        FakeOp::UploadSimple => {
            let content_type = parts.headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
            let Some((metadata, content)) = parse_multipart(content_type, &body) else {
                return error_response(400, "badContent", "malformed multipart/related body");
            };
            if segments.len() == 5 {
                finish_target(&mut state, &SessionTarget::Update(id(4).to_string()), &metadata, content)
            } else {
                finish_target(&mut state, &SessionTarget::Create, &metadata, content)
            }
        }
        FakeOp::UploadStart => {
            let Ok(metadata) = serde_json::from_slice::<Value>(&body) else {
                return error_response(400, "parseError", "invalid JSON");
            };
            let total = parts
                .headers
                .get("x-upload-content-length")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            let Some(total) = total else {
                return error_response(400, "badRequest", "X-Upload-Content-Length required");
            };
            let target = if segments.len() == 5 {
                SessionTarget::Update(id(4).to_string())
            } else {
                SessionTarget::Create
            };
            state.next_id += 1;
            let session_id = format!("session-{}", state.next_id);
            state.sessions.insert(
                session_id.clone(),
                Session {
                    target,
                    metadata,
                    total,
                    received: Vec::new(),
                    completed: None,
                },
            );
            let mut response = empty_response(200);
            if let Ok(value) = format!("http://{host}/upload/session/{session_id}?upload_id=u{session_id}").parse() {
                response.headers_mut().insert(LOCATION, value);
            }
            response
        }
        FakeOp::UploadChunk | FakeOp::UploadStatus => session_put(&mut state, id(2), &parts.headers, body, fault),
    }
}

/// OAuth 2.0 JWT-bearer token endpoint: validates the grant shape, records the assertion and issues
/// the token Drive calls currently require.
fn token_exchange(shared: &Arc<Shared>, body: &Bytes) -> Response<Body> {
    let mut state = shared.lock();
    if let Some((status, error)) = state.token_failure.clone() {
        return json_response(status, &json!({ "error": error, "error_description": "injected token failure" }));
    }
    let form: HashMap<String, String> = Url::parse(&format!("http://fake/?{}", String::from_utf8_lossy(body)))
        .map(|url| url.query_pairs().map(|(k, v)| (k.into_owned(), v.into_owned())).collect())
        .unwrap_or_default();
    let grant_ok = form
        .get("grant_type")
        .is_some_and(|g| g == "urn:ietf:params:oauth:grant-type:jwt-bearer");
    let assertion = form.get("assertion").cloned().unwrap_or_default();
    if !grant_ok || assertion.split('.').count() != 3 {
        return json_response(
            400,
            &json!({ "error": "invalid_request", "error_description": "expected a JWT-bearer grant" }),
        );
    }
    state.token_assertions.push(assertion);
    let token = if state.accept_any_token || state.required_token.is_empty() {
        DEFAULT_TOKEN.to_string()
    } else {
        state.required_token.clone()
    };
    json_response(200, &json!({ "access_token": token, "expires_in": 3600, "token_type": "Bearer" }))
}

fn classify(method: &Method, segments: &[&str], query: &HashMap<String, String>, headers: &hyper::HeaderMap) -> Option<FakeOp> {
    let upload_type = query.get("uploadType").map(String::as_str);
    match (method.as_str(), segments) {
        ("GET", ["drive", "v3", "files"]) => Some(FakeOp::List),
        ("GET", ["drive", "v3", "files", _]) => Some(if query.get("alt").is_some_and(|v| v == "media") {
            FakeOp::Download
        } else {
            FakeOp::GetMetadata
        }),
        ("POST", ["drive", "v3", "files"]) => Some(FakeOp::CreateMetadata),
        ("PATCH", ["drive", "v3", "files", _]) => Some(FakeOp::UpdateMetadata),
        ("DELETE", ["drive", "v3", "files", _]) => Some(FakeOp::Delete),
        ("POST", ["upload", "drive", "v3", "files"]) | ("PATCH", ["upload", "drive", "v3", "files", _]) => match upload_type {
            Some("multipart") => Some(FakeOp::UploadSimple),
            Some("resumable") => Some(FakeOp::UploadStart),
            _ => None,
        },
        ("PUT", ["upload", "session", _]) => {
            let probe = headers
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("bytes */"));
            Some(if probe { FakeOp::UploadStatus } else { FakeOp::UploadChunk })
        }
        _ => None,
    }
}

fn take_fault(state: &mut State, op: FakeOp) -> Option<FaultKind> {
    let mut fired = None;
    for (index, fault) in state.faults.iter_mut().enumerate() {
        if fault.times == 0 || fault.op.is_some_and(|o| o != op) {
            continue;
        }
        if fault.after > 0 {
            fault.after -= 1;
            continue;
        }
        fault.times -= 1;
        fired = Some((index, fault.kind.clone()));
        break;
    }
    let (index, kind) = fired?;
    if state.faults[index].times == 0 {
        state.faults.remove(index);
    }
    Some(kind)
}

// ---------------------------------------------------------------- operations

fn insert_file(state: &mut State, metadata: &Value, content: Bytes) -> StoredFile {
    state.next_id += 1;
    state.next_seq += 1;
    let id = format!("file-{:06}", state.next_id);
    let mut view = FakeFileView {
        id: id.clone(),
        name: String::new(),
        mime_type: "application/octet-stream".to_string(),
        parents: Vec::new(),
        trashed: false,
        properties: BTreeMap::new(),
        app_properties: BTreeMap::new(),
        description: None,
        content,
    };
    apply_metadata(&mut view, metadata);
    let stored = StoredFile {
        view,
        seq: state.next_seq,
    };
    state.files.insert(id, stored.clone());
    stored
}

fn apply_metadata(view: &mut FakeFileView, metadata: &Value) {
    if let Some(name) = metadata.get("name").and_then(Value::as_str) {
        view.name = name.to_string();
    }
    if let Some(mime) = metadata.get("mimeType").and_then(Value::as_str) {
        view.mime_type = mime.to_string();
    }
    if let Some(parents) = metadata.get("parents").and_then(Value::as_array) {
        view.parents = parents.iter().filter_map(Value::as_str).map(str::to_string).collect();
    }
    if let Some(trashed) = metadata.get("trashed").and_then(Value::as_bool) {
        view.trashed = trashed;
    }
    if let Some(description) = metadata.get("description").and_then(Value::as_str) {
        view.description = Some(description.to_string());
    }
    merge_properties(&mut view.properties, metadata.get("properties"));
    merge_properties(&mut view.app_properties, metadata.get("appProperties"));
}

/// Drive semantics: present keys are set, `null` removes.
fn merge_properties(target: &mut BTreeMap<String, String>, patch: Option<&Value>) {
    let Some(Value::Object(entries)) = patch else {
        return;
    };
    for (key, value) in entries {
        match value {
            Value::Null => {
                target.remove(key);
            }
            Value::String(text) => {
                target.insert(key.clone(), text.clone());
            }
            _ => {}
        }
    }
}

fn file_json(view: &FakeFileView) -> Value {
    let mut out = Map::new();
    out.insert("id".into(), json!(view.id));
    out.insert("name".into(), json!(view.name));
    out.insert("mimeType".into(), json!(view.mime_type));
    out.insert("parents".into(), json!(view.parents));
    out.insert("trashed".into(), json!(view.trashed));
    out.insert("properties".into(), json!(view.properties));
    out.insert("appProperties".into(), json!(view.app_properties));
    if view.mime_type != FOLDER_MIME_TYPE {
        out.insert("size".into(), json!(view.content.len().to_string()));
    }
    if let Some(description) = &view.description {
        out.insert("description".into(), json!(description));
    }
    Value::Object(out)
}

fn limit_reached(state: &State) -> bool {
    state.item_limit.is_some_and(|limit| state.files.len() >= limit)
}

fn parents_exist(state: &State, metadata: &Value) -> bool {
    metadata
        .get("parents")
        .and_then(Value::as_array)
        .is_none_or(|parents| parents.iter().filter_map(Value::as_str).all(|p| state.files.contains_key(p)))
}

fn create(state: &mut State, metadata: &Value, content: Bytes) -> Result<Value, Reject> {
    if limit_reached(state) {
        return Err(Reject(
            403,
            "teamDriveFileLimitExceeded",
            "The file limit for this shared drive has been exceeded.",
        ));
    }
    if !parents_exist(state, metadata) {
        return Err(NOT_FOUND);
    }
    let stored = insert_file(state, metadata, content);
    Ok(file_json(&stored.view))
}

fn finalize(state: &mut State, target: &SessionTarget, metadata: &Value, content: Bytes) -> Result<Value, Reject> {
    match target {
        SessionTarget::Create => create(state, metadata, content),
        SessionTarget::Update(file_id) => {
            let stored = state.files.get_mut(file_id).ok_or(NOT_FOUND)?;
            apply_metadata(&mut stored.view, metadata);
            stored.view.content = content;
            Ok(file_json(&stored.view))
        }
    }
}

fn finish_target(state: &mut State, target: &SessionTarget, metadata: &Value, content: Bytes) -> Response<Body> {
    match finalize(state, target, metadata, content) {
        Ok(value) => json_response(200, &value),
        Err(reject) => reject.response(),
    }
}

fn update_metadata(state: &mut State, file_id: &str, patch: &Value, query: &HashMap<String, String>) -> Response<Body> {
    let Some(stored) = state.files.get_mut(file_id) else {
        return not_found();
    };
    // `parents` in a PATCH body is read-only on Drive; re-parenting goes through the query.
    let mut body = patch.clone();
    if let Value::Object(map) = &mut body {
        map.remove("parents");
    }
    apply_metadata(&mut stored.view, &body);
    for removed in query.get("removeParents").map(|v| v.split(',')).into_iter().flatten() {
        stored.view.parents.retain(|p| p != removed);
    }
    if let Some(added) = query.get("addParents") {
        for parent in added.split(',').filter(|p| !p.is_empty()) {
            if !stored.view.parents.iter().any(|p| p == parent) {
                stored.view.parents.push(parent.to_string());
            }
        }
    }
    json_response(200, &file_json(&stored.view))
}

fn download(state: &State, file_id: &str, headers: &hyper::HeaderMap, fault: Option<FaultKind>) -> Response<Body> {
    let Some(stored) = state.files.get(file_id) else {
        return not_found();
    };
    if stored.view.mime_type == FOLDER_MIME_TYPE {
        return error_response(403, "fileNotDownloadable", "folders have no content");
    }
    let content = &stored.view.content;
    let total = content.len();
    let (status, slice, content_range) = match headers.get(RANGE).and_then(|v| v.to_str().ok()) {
        None => (200, content.clone(), None),
        Some(spec) => match parse_range(spec, total) {
            Some((start, end)) => (206, content.slice(start..=end), Some(format!("bytes {start}-{end}/{total}"))),
            None => return error_response(416, "requestedRangeNotSatisfiable", "range not satisfiable"),
        },
    };
    let declared = slice.len();
    let body: Body = match fault {
        Some(FaultKind::TruncateBody { after_bytes }) => {
            let cut = after_bytes.min(declared);
            // The pause lets the response head and first bytes reach the client before the abort.
            let head = futures::stream::iter([Ok(Frame::data(slice.slice(..cut)))]);
            let abort = futures::stream::once(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Err::<Frame<Bytes>, _>(std::io::Error::other("injected truncation"))
            });
            BoxBody::new(StreamBody::new(futures::StreamExt::chain(head, abort)))
        }
        _ => full(slice),
    };
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    if let Ok(value) = declared.to_string().parse() {
        response.headers_mut().insert(CONTENT_LENGTH, value);
    }
    if let Some(range) = content_range
        && let Ok(value) = range.parse()
    {
        response.headers_mut().insert(CONTENT_RANGE, value);
    }
    response
}

/// `bytes=S-E` or `bytes=S-` against a body of `total` bytes; inclusive indices.
fn parse_range(spec: &str, total: usize) -> Option<(usize, usize)> {
    let (start, end) = spec.strip_prefix("bytes=")?.split_once('-')?;
    let start: usize = start.parse().ok()?;
    let end = if end.is_empty() {
        total.checked_sub(1)?
    } else {
        end.parse::<usize>().ok()?.min(total.checked_sub(1)?)
    };
    (start <= end).then_some((start, end))
}

fn list(state: &State, query: &HashMap<String, String>) -> Response<Body> {
    let Some(clauses) = parse_query(query.get("q").map_or("", String::as_str)) else {
        return error_response(400, "invalidQuery", "unsupported or malformed q");
    };
    let mut matches: Vec<&StoredFile> = state
        .files
        .values()
        .filter(|f| clauses.iter().all(|c| c.matches(&f.view)))
        .collect();
    matches.sort_by_key(|f| f.seq);
    let requested = query.get("pageSize").and_then(|v| v.parse::<usize>().ok()).unwrap_or(100);
    let page_size = state.page_size_cap.map_or(requested, |cap| cap.min(requested)).max(1);
    let offset = query.get("pageToken").and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
    let page: Vec<Value> = matches
        .iter()
        .skip(offset)
        .take(page_size)
        .map(|f| file_json(&f.view))
        .collect();
    let mut out = json!({ "files": page });
    if offset + page_size < matches.len() {
        out["nextPageToken"] = json!((offset + page_size).to_string());
    }
    json_response(200, &out)
}

fn session_put(
    state: &mut State,
    session_id: &str,
    headers: &hyper::HeaderMap,
    body: Bytes,
    fault: Option<FaultKind>,
) -> Response<Body> {
    let Some(range) = headers.get(CONTENT_RANGE).and_then(|v| v.to_str().ok()).map(str::to_string) else {
        return error_response(400, "badRequest", "Content-Range required");
    };
    let Some(session) = state.sessions.get_mut(session_id) else {
        return not_found();
    };
    if let Some(done) = &session.completed {
        return json_response(200, done);
    }
    if range.starts_with("bytes */") {
        return resume_response(session);
    }
    let Some((start, _end, total)) = parse_content_range(&range) else {
        return error_response(400, "invalidContentRange", "malformed Content-Range");
    };
    let held = u64::try_from(session.received.len()).unwrap_or(u64::MAX);
    if total != session.total || start > held {
        return error_response(400, "invalidContentRange", "chunk does not continue the session");
    }
    // Bytes the server already holds (a resend after a lost response) are skipped, not duplicated.
    let skip = usize::try_from(held - start).unwrap_or(usize::MAX).min(body.len());
    let fresh = &body[skip..];
    let interrupted = matches!(fault, Some(FaultKind::InterruptChunk { .. }));
    let take = match fault {
        Some(FaultKind::InterruptChunk { accept_bytes }) => accept_bytes.min(fresh.len()),
        _ => fresh.len(),
    };
    session.received.extend_from_slice(&fresh[..take]);
    if u64::try_from(session.received.len()).unwrap_or(u64::MAX) >= session.total {
        // Every byte arrived, so the file exists even when the response is then lost.
        let (target, metadata, content) =
            (session.target.clone(), session.metadata.clone(), Bytes::from(session.received.clone()));
        return match finalize(state, &target, &metadata, content) {
            Ok(value) => {
                if let Some(session) = state.sessions.get_mut(session_id) {
                    session.completed = Some(value.clone());
                }
                if interrupted {
                    error_response(503, "backendError", "injected interruption")
                } else {
                    json_response(200, &value)
                }
            }
            Err(reject) => reject.response(),
        };
    }
    if interrupted {
        return error_response(503, "backendError", "injected interruption");
    }
    resume_response(session)
}

fn resume_response(session: &Session) -> Response<Body> {
    let mut response = empty_response(308);
    if !session.received.is_empty()
        && let Ok(value) = format!("bytes=0-{}", session.received.len() - 1).parse()
    {
        response.headers_mut().insert(RANGE, value);
    }
    response
}

/// `bytes S-E/TOTAL`
fn parse_content_range(spec: &str) -> Option<(u64, u64, u64)> {
    let (span, total) = spec.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

// ---------------------------------------------------------------- multipart/related

fn parse_multipart(content_type: &str, body: &[u8]) -> Option<(Value, Bytes)> {
    let boundary = content_type.split("boundary=").nth(1)?.trim().trim_matches('"');
    let delimiter = format!("--{boundary}").into_bytes();
    let first = find(body, &delimiter, 0)? + delimiter.len();
    let first_body = find(body, b"\r\n\r\n", first)? + 4;
    let second_delimiter = [b"\r\n".as_slice(), &delimiter].concat();
    let first_end = find(body, &second_delimiter, first_body)?;
    let metadata: Value = serde_json::from_slice(&body[first_body..first_end]).ok()?;
    let second_body = find(body, b"\r\n\r\n", first_end + second_delimiter.len())? + 4;
    let closing = [b"\r\n".as_slice(), &delimiter, b"--"].concat();
    let second_end = rfind(body, &closing)?;
    (second_end >= second_body).then(|| (metadata, Bytes::copy_from_slice(&body[second_body..second_end])))
}

fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    haystack
        .get(from..)?
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|p| p + from)
}

fn rfind(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).rposition(|w| w == needle)
}

// ---------------------------------------------------------------- q parsing

enum Clause {
    Parent(String),
    Name(String),
    Mime(String),
    Trashed(bool),
    AppProperty(String, String),
}

impl Clause {
    fn matches(&self, file: &FakeFileView) -> bool {
        match self {
            Self::Parent(id) => file.parents.iter().any(|p| p == id),
            Self::Name(name) => &file.name == name,
            Self::Mime(mime) => &file.mime_type == mime,
            Self::Trashed(flag) => file.trashed == *flag,
            Self::AppProperty(key, value) => file.app_properties.get(key) == Some(value),
        }
    }
}

struct Cursor<'a> {
    rest: &'a str,
}

impl Cursor<'_> {
    fn skip_ws(&mut self) {
        self.rest = self.rest.trim_start();
    }

    fn eat(&mut self, token: &str) -> bool {
        self.skip_ws();
        match self.rest.strip_prefix(token) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn literal(&mut self) -> Option<String> {
        self.skip_ws();
        let mut chars = self.rest.char_indices();
        if chars.next()?.1 != '\'' {
            return None;
        }
        let mut out = String::new();
        let mut escaped = false;
        for (index, c) in chars {
            if escaped {
                out.push(c);
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '\'' {
                self.rest = &self.rest[index + 1..];
                return Some(out);
            } else {
                out.push(c);
            }
        }
        None
    }
}

fn parse_query(q: &str) -> Option<Vec<Clause>> {
    let mut cursor = Cursor { rest: q };
    let mut clauses = Vec::new();
    loop {
        cursor.skip_ws();
        let clause = if cursor.rest.starts_with('\'') {
            let id = cursor.literal()?;
            (cursor.eat("in") && cursor.eat("parents")).then_some(Clause::Parent(id))?
        } else if cursor.eat("name") {
            cursor.eat("=").then_some(())?;
            Clause::Name(cursor.literal()?)
        } else if cursor.eat("mimeType") {
            cursor.eat("=").then_some(())?;
            Clause::Mime(cursor.literal()?)
        } else if cursor.eat("trashed") {
            cursor.eat("=").then_some(())?;
            if cursor.eat("true") {
                Clause::Trashed(true)
            } else if cursor.eat("false") {
                Clause::Trashed(false)
            } else {
                return None;
            }
        } else if cursor.eat("appProperties") {
            let opened = cursor.eat("has") && cursor.eat("{") && cursor.eat("key") && cursor.eat("=");
            opened.then_some(())?;
            let key = cursor.literal()?;
            let joined = cursor.eat("and") && cursor.eat("value") && cursor.eat("=");
            joined.then_some(())?;
            let value = cursor.literal()?;
            cursor.eat("}").then_some(())?;
            Clause::AppProperty(key, value)
        } else {
            return None;
        };
        clauses.push(clause);
        cursor.skip_ws();
        if cursor.rest.is_empty() {
            return Some(clauses);
        }
        cursor.eat("and").then_some(())?;
    }
}

// ---------------------------------------------------------------- responses

fn full(bytes: Bytes) -> Body {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

fn empty_response(status: u16) -> Response<Body> {
    let mut response = Response::new(full(Bytes::new()));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    response
}

fn json_response(status: u16, value: &Value) -> Response<Body> {
    let mut response = Response::new(full(Bytes::from(value.to_string())));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    response
        .headers_mut()
        .insert(CONTENT_TYPE, hyper::header::HeaderValue::from_static("application/json; charset=UTF-8"));
    response
}

fn error_response(status: u16, reason: &str, message: &str) -> Response<Body> {
    json_response(
        status,
        &json!({ "error": { "code": status, "message": message, "errors": [{ "reason": reason, "message": message }] } }),
    )
}

fn not_found() -> Response<Body> {
    NOT_FOUND.response()
}

/// Status, reason, and message of a Drive-style error body.
struct Reject(u16, &'static str, &'static str);

const NOT_FOUND: Reject = Reject(404, "notFound", "File not found");

impl Reject {
    fn response(&self) -> Response<Body> {
        error_response(self.0, self.1, self.2)
    }
}

async fn collect_limited(incoming: Incoming) -> Option<Bytes> {
    let collected = http_body_util::Limited::new(incoming, MAX_REQUEST_BYTES)
        .collect()
        .await
        .ok()?;
    Some(collected.to_bytes())
}
