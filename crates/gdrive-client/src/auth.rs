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
use google_cloud_auth::credentials::service_account::{AccessSpecifier, Builder as ServiceAccountBuilder};
use google_cloud_auth::credentials::{CacheableResource, Credentials};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use std::sync::Mutex;

/// Full Drive scope. `drive.file` cannot re-read or enumerate backups a service account wrote earlier.
pub const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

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
/// `google-cloud-auth` caches tokens internally; a forced refresh rebuilds the credentials
/// so the next call performs a fresh token exchange.
pub struct ServiceAccountTokens {
    key: serde_json::Value,
    credentials: Mutex<Credentials>,
}

impl ServiceAccountTokens {
    /// Parse a service-account key. Error text never echoes the key material.
    pub fn from_json(service_account_json: &str) -> Result<Self, DriveError> {
        let key: serde_json::Value = serde_json::from_str(service_account_json)
            .map_err(|_| DriveError::auth_static("service account key is not valid JSON"))?;
        let credentials = Self::build(&key)?;
        Ok(Self {
            key,
            credentials: Mutex::new(credentials),
        })
    }

    fn build(key: &serde_json::Value) -> Result<Credentials, DriveError> {
        ServiceAccountBuilder::new(key.clone())
            .with_access_specifier(AccessSpecifier::from_scopes([DRIVE_SCOPE]))
            .build()
            .map_err(|_| DriveError::auth_static("service account key is not usable"))
    }

    fn current(&self, force_refresh: bool) -> Result<Credentials, DriveError> {
        let mut guard = self
            .credentials
            .lock()
            .map_err(|_| DriveError::auth_static("credential state poisoned"))?;
        if force_refresh {
            *guard = Self::build(&self.key)?;
        }
        Ok(guard.clone())
    }
}

impl std::fmt::Debug for ServiceAccountTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ServiceAccountTokens(<redacted>)")
    }
}

impl TokenProvider for ServiceAccountTokens {
    fn authorization(&self, force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>> {
        Box::pin(async move {
            let credentials = self.current(force_refresh)?;
            // The credential error text can include token-endpoint response detail; keep it out of the error.
            let headers = match credentials.headers(http::Extensions::new()).await {
                Ok(CacheableResource::New { data, .. }) => data,
                Ok(CacheableResource::NotModified) => return Err(DriveError::auth_static("no token returned")),
                Err(_) => return Err(DriveError::auth_static("token exchange failed")),
            };
            let mut value = headers
                .get(AUTHORIZATION)
                .cloned()
                .ok_or_else(|| DriveError::auth_static("credentials returned no authorization header"))?;
            value.set_sensitive(true);
            Ok(value)
        })
    }
}
