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

//! `ServiceAccountTokens` with a real (generated) RSA key: the credential flow signs a bearer JWT
//! locally, and `DriveClient` presents exactly that token to the API.

use futures::future::BoxFuture;
use rcgen::{KeyPair, PKCS_RSA_SHA256};
use reqwest::header::HeaderValue;
use rustfs_gdrive_client::fake_drive::FakeDrive;
use rustfs_gdrive_client::{DRIVE_SCOPE, DriveClient, DriveError, ServiceAccountTokens, TokenProvider};
use std::sync::Arc;

const CLIENT_EMAIL: &str = "backup@rustfs-test.iam.gserviceaccount.com";
const KEY_ID: &str = "test-key-id";

fn generated_key_json() -> String {
    let key = KeyPair::generate_for(&PKCS_RSA_SHA256).expect("generate RSA key pair");
    serde_json::json!({
        "type": "service_account",
        "project_id": "rustfs-test",
        "private_key_id": KEY_ID,
        "private_key": key.serialize_pem(),
        "client_email": CLIENT_EMAIL,
        "client_id": "1",
        "token_uri": "https://oauth2.googleapis.com/token",
    })
    .to_string()
}

fn decode_segment(segment: &str) -> serde_json::Value {
    let bytes = base64_simd::URL_SAFE_NO_PAD
        .decode_to_vec(segment.as_bytes())
        .expect("JWT segment is base64url");
    serde_json::from_slice(&bytes).expect("JWT segment is JSON")
}

fn bearer(value: &HeaderValue) -> &str {
    value
        .to_str()
        .expect("authorization header is ASCII")
        .strip_prefix("Bearer ")
        .expect("authorization header is a bearer token")
}

/// Shares one `ServiceAccountTokens` between the test and the client under test.
struct Shared(Arc<ServiceAccountTokens>);

impl TokenProvider for Shared {
    fn authorization(&self, force_refresh: bool) -> BoxFuture<'_, Result<HeaderValue, DriveError>> {
        self.0.authorization(force_refresh)
    }
}

#[tokio::test]
async fn service_account_issues_a_signed_drive_scoped_jwt() {
    let tokens = ServiceAccountTokens::from_json(&generated_key_json()).expect("usable key");
    let header = tokens.authorization(false).await.expect("token");
    assert!(header.is_sensitive(), "token header must be marked sensitive");
    assert!(
        !format!("{tokens:?} {header:?}").contains(bearer(&header)),
        "Debug output leaked the token"
    );

    let jwt = bearer(&header);
    let segments: Vec<&str> = jwt.split('.').collect();
    assert_eq!(segments.len(), 3, "header.claims.signature");
    let head = decode_segment(segments[0]);
    assert_eq!(head["alg"], "RS256");
    assert_eq!(head["kid"], KEY_ID);
    let claims = decode_segment(segments[1]);
    assert_eq!(claims["iss"], CLIENT_EMAIL);
    assert_eq!(claims["sub"], CLIENT_EMAIL);
    assert_eq!(claims["scope"], DRIVE_SCOPE);
    assert!(claims["exp"].as_i64() > claims["iat"].as_i64(), "token must expire after it is issued");
    assert!(!segments[2].is_empty(), "signature segment must be present");

    let refreshed = tokens.authorization(true).await.expect("token after forced refresh");
    let refreshed_claims = decode_segment(bearer(&refreshed).split('.').nth(1).expect("claims segment"));
    assert_eq!(refreshed_claims["scope"], DRIVE_SCOPE);
}

#[tokio::test]
async fn client_presents_the_service_account_token_to_drive() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let tokens = Arc::new(ServiceAccountTokens::from_json(&generated_key_json()).expect("usable key"));
    let header = tokens.authorization(false).await.expect("token");
    drive.require_token(bearer(&header));

    let client = DriveClient::with_token_provider(Arc::new(Shared(tokens)), drive.client_options()).expect("build client");
    let folder = client
        .ensure_folder(drive.drive_id(), "signed-in")
        .await
        .expect("a request signed by the service account is accepted");
    assert!(drive.file(&folder).is_some(), "folder must exist in the fake");

    drive.require_token("some-other-token");
    let err = client
        .ensure_folder(drive.drive_id(), "rejected")
        .await
        .expect_err("a token Drive rejects must surface as an error");
    assert!(matches!(err, DriveError::Auth(_)), "got {err:?}");
}

#[tokio::test]
async fn a_fake_that_accepts_any_token_still_refuses_a_request_without_one() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    drive.accept_any_token();

    let tokens = Arc::new(ServiceAccountTokens::from_json(&generated_key_json()).expect("usable key"));
    let client = DriveClient::with_token_provider(Arc::new(Shared(tokens)), drive.client_options()).expect("build client");
    client
        .ensure_folder(drive.drive_id(), "any-token")
        .await
        .expect("a signed token is accepted without knowing it in advance");

    let raw = reqwest::Client::builder().no_proxy().build().expect("http client");
    let url = format!("{}/drive/v3/files/{}?supportsAllDrives=true", drive.base_url(), drive.drive_id());
    let anonymous = raw.get(&url).send().await.expect("anonymous request");
    assert_eq!(anonymous.status().as_u16(), 401);

    drive.require_token("exact-token");
    let err = client
        .ensure_folder(drive.drive_id(), "now-rejected")
        .await
        .expect_err("requiring a token turns the wildcard off");
    assert!(matches!(err, DriveError::Auth(_)), "got {err:?}");
}
