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

//! Access-token sources. Tokens are only ever returned as sensitive header values.

use crate::error::DriveError;
use futures::future::BoxFuture;
use google_cloud_auth::credentials::service_account::Builder as ServiceAccountBuilder;
use google_cloud_auth::signer::Signer;
use reqwest::Url;
use reqwest::header::{CONTENT_TYPE, HeaderValue};
use serde_json::json;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Full Drive scope. `drive.file` cannot re-read or enumerate backups a service account wrote earlier.
pub const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

/// Token endpoint used when the key file names none.
const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
/// Form-encoded `urn:ietf:params:oauth:grant-type:jwt-bearer`.
const JWT_BEARER_GRANT_FORM: &str = "urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer";
/// Lifetime requested for each signed assertion; Google caps it at one hour.
const ASSERTION_LIFETIME_SECS: u64 = 3600;
/// Refresh a cached access token this long before it expires.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest token-endpoint error text kept in [`DriveError::Auth`].
const MAX_TOKEN_ERROR_CHARS: usize = 200;

/// Source of the `Authorization` header for Drive requests.
pub trait TokenProvider: Send + Sync + 'static {
    /// Return the header value. `force_refresh` is set after Drive rejected the previous token.
    fn authorization(&self, force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>>;
}

/// Fixed bearer token, for tests and externally managed tokens.
pub struct StaticToken(HeaderValue);

impl StaticToken {
    pub fn new(token: &str) -> Result<Self, DriveError> {
        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| DriveError::auth_static("bearer token contains invalid characters"))?;
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

impl std::fmt::Debug for StaticToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StaticToken(<redacted>)")
    }
}

impl TokenProvider for StaticToken {
    fn authorization(&self, _force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>> {
        let value = self.0.clone();
        Box::pin(async move { Ok(value) })
    }
}

/// Service-account credentials with the `drive` scope.
///
/// Uses the OAuth 2.0 JWT-bearer grant: a signed assertion is exchanged at the key's `token_uri`
/// for an access token. A self-signed JWT presented directly to Drive is not enough, because Drive
/// rejects it for Shared Drive listings ("granted scopes do not give access to all of the requested
/// spaces"). Tokens are cached until shortly before they expire.
pub struct ServiceAccountTokens {
    signer: Signer,
    client_email: String,
    token_uri: String,
    http: reqwest::Client,
    cached: Mutex<Option<CachedToken>>,
}

struct CachedToken {
    header: HeaderValue,
    refresh_at: Instant,
}

#[derive(serde::Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: Option<u64>,
}

#[derive(serde::Deserialize, Default)]
struct TokenErrorResponse {
    #[serde(default)]
    error: String,
    #[serde(default)]
    error_description: String,
}

impl ServiceAccountTokens {
    /// Parse a service-account key. Error text never echoes the key material.
    pub fn from_json(service_account_json: &str) -> Result<Self, DriveError> {
        let key: serde_json::Value = serde_json::from_str(service_account_json)
            .map_err(|_| DriveError::auth_static("service account key is not valid JSON"))?;
        let client_email = key
            .get("client_email")
            .and_then(serde_json::Value::as_str)
            .filter(|email| !email.is_empty())
            .ok_or_else(|| DriveError::auth_static("service account key has no client_email"))?
            .to_string();
        let token_uri = key
            .get("token_uri")
            .and_then(serde_json::Value::as_str)
            .filter(|uri| !uri.is_empty())
            .unwrap_or(DEFAULT_TOKEN_URI)
            .to_string();
        let loopback = validate_token_uri(&token_uri)?;
        let signer = ServiceAccountBuilder::new(key)
            .build_signer()
            .map_err(|_| DriveError::auth_static("service account key is not usable"))?;
        let mut http = reqwest::Client::builder().timeout(TOKEN_REQUEST_TIMEOUT);
        if loopback {
            http = http.no_proxy();
        }
        let http = http
            .build()
            .map_err(|_| DriveError::auth_static("token endpoint client could not be built"))?;
        Ok(Self {
            signer,
            client_email,
            token_uri,
            http,
            cached: Mutex::new(None),
        })
    }

    fn cached(&self) -> Option<HeaderValue> {
        let guard = self.cached.lock().ok()?;
        guard
            .as_ref()
            .filter(|token| Instant::now() < token.refresh_at)
            .map(|token| token.header.clone())
    }

    async fn signed_assertion(&self) -> Result<String, DriveError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| DriveError::auth_static("system clock is before the Unix epoch"))?
            .as_secs();
        let header = json!({ "alg": "RS256", "typ": "JWT" });
        let claims = json!({
            "iss": self.client_email,
            "scope": DRIVE_SCOPE,
            "aud": self.token_uri,
            "iat": now,
            "exp": now.saturating_add(ASSERTION_LIFETIME_SECS),
        });
        let signing_input = format!("{}.{}", base64url(header.to_string()), base64url(claims.to_string()));
        let signature = self
            .signer
            .sign(signing_input.as_bytes())
            .await
            .map_err(|_| DriveError::auth_static("signing the token request failed"))?;
        Ok(format!("{signing_input}.{}", base64url(&signature)))
    }

    async fn exchange(&self) -> Result<CachedToken, DriveError> {
        let assertion = self.signed_assertion().await?;
        // Base64url and '.' need no form encoding.
        let form = format!("grant_type={JWT_BEARER_GRANT_FORM}&assertion={assertion}");
        let response = self
            .http
            .post(&self.token_uri)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form)
            .send()
            .await
            .map_err(|err| DriveError::Io(std::io::Error::other(format!("token request failed: {}", err.without_url()))))?;
        let status = response.status().as_u16();
        let body = response
            .bytes()
            .await
            .map_err(|_| DriveError::Decode("token response body".to_string()))?;
        match status {
            200..=299 => {}
            429 => return Err(DriveError::RateLimited { retry_after: None }),
            408 | 500..=599 => return Err(DriveError::Transient(status)),
            _ => return Err(DriveError::Auth(token_error_text(status, &body))),
        }
        let token: TokenResponse =
            serde_json::from_slice(&body).map_err(|_| DriveError::Decode("token response is not a token".to_string()))?;
        let mut header = HeaderValue::from_str(&format!("Bearer {}", token.access_token))
            .map_err(|_| DriveError::Decode("access token contains invalid characters".to_string()))?;
        header.set_sensitive(true);
        let lifetime = Duration::from_secs(token.expires_in.unwrap_or(ASSERTION_LIFETIME_SECS));
        Ok(CachedToken {
            header,
            refresh_at: Instant::now() + lifetime.saturating_sub(REFRESH_MARGIN),
        })
    }
}

/// Require HTTPS for the token endpoint, except on loopback (tests). Returns whether it is loopback.
fn validate_token_uri(token_uri: &str) -> Result<bool, DriveError> {
    let url = Url::parse(token_uri).map_err(|_| DriveError::auth_static("service account token_uri is not a URL"))?;
    let loopback = matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
    match url.scheme() {
        "https" => Ok(loopback),
        "http" if loopback => Ok(true),
        _ => Err(DriveError::auth_static("service account token_uri must use https")),
    }
}

fn base64url(data: impl AsRef<[u8]>) -> String {
    base64_simd::URL_SAFE_NO_PAD.encode_to_string(data.as_ref())
}

/// `status: error: description` from an OAuth error body. It names the failure (for example
/// `invalid_grant`) and never contains the assertion or key material.
fn token_error_text(status: u16, body: &[u8]) -> String {
    let parsed: TokenErrorResponse = serde_json::from_slice(body).unwrap_or_default();
    let mut text = format!("token endpoint returned {status}");
    if !parsed.error.is_empty() {
        text.push_str(": ");
        text.push_str(&parsed.error);
    }
    if !parsed.error_description.is_empty() {
        text.push_str(": ");
        text.push_str(&parsed.error_description);
    }
    text.chars().take(MAX_TOKEN_ERROR_CHARS).collect()
}

impl std::fmt::Debug for ServiceAccountTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ServiceAccountTokens(<redacted>)")
    }
}

impl TokenProvider for ServiceAccountTokens {
    fn authorization(&self, force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>> {
        Box::pin(async move {
            if !force_refresh && let Some(header) = self.cached() {
                return Ok(header);
            }
            // No lock is held across the exchange; concurrent refreshes may each fetch a token,
            // and the last one stored wins.
            let token = self.exchange().await?;
            let header = token.header.clone();
            if let Ok(mut guard) = self.cached.lock() {
                *guard = Some(token);
            }
            Ok(header)
        })
    }
}
