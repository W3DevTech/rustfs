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

//! `ServiceAccountTokens` with a real (generated) RSA key against the fake's OAuth token endpoint:
//! the provider signs a JWT-bearer assertion, exchanges it for an access token, and `DriveClient`
//! presents that access token to the API.

use futures::future::BoxFuture;
use rcgen::{KeyPair, PKCS_RSA_SHA256};
use reqwest::header::HeaderValue;
use rustfs_gdrive_client::fake_drive::FakeDrive;
use rustfs_gdrive_client::{DRIVE_SCOPE, DriveClient, DriveError, ServiceAccountTokens, TokenProvider};
use std::sync::Arc;

const CLIENT_EMAIL: &str = "backup@rustfs-test.iam.gserviceaccount.com";

fn key_json(token_uri: &str) -> String {
    let key = KeyPair::generate_for(&PKCS_RSA_SHA256).expect("generate RSA key pair");
    serde_json::json!({
        "type": "service_account",
        "project_id": "rustfs-test",
        "private_key_id": "test-key-id",
        "private_key": key.serialize_pem(),
        "client_email": CLIENT_EMAIL,
        "client_id": "1",
        "token_uri": token_uri,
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
async fn exchanges_a_drive_scoped_assertion_and_caches_the_access_token() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    drive.require_token("issued-access-token");
    let tokens = ServiceAccountTokens::from_json(&key_json(&drive.token_uri())).expect("usable key");

    let header = tokens.authorization(false).await.expect("token exchange");
    assert_eq!(bearer(&header), "issued-access-token", "Drive must receive the exchanged access token");
    assert!(header.is_sensitive(), "token header must be marked sensitive");
    assert!(
        !format!("{tokens:?} {header:?}").contains("issued-access-token"),
        "Debug output leaked the token"
    );

    let assertions = drive.token_assertions();
    assert_eq!(assertions.len(), 1, "one exchange for the first token");
    let segments: Vec<&str> = assertions[0].split('.').collect();
    assert_eq!(segments.len(), 3, "header.claims.signature");
    assert_eq!(decode_segment(segments[0])["alg"], "RS256");
    let claims = decode_segment(segments[1]);
    assert_eq!(claims["iss"], CLIENT_EMAIL);
    assert_eq!(claims["scope"], DRIVE_SCOPE);
    assert_eq!(claims["aud"], drive.token_uri(), "the assertion audience is the token endpoint");
    assert!(
        claims["exp"].as_u64() > claims["iat"].as_u64(),
        "assertion must expire after it is issued"
    );
    assert!(!segments[2].is_empty(), "signature segment must be present");

    tokens.authorization(false).await.expect("cached token");
    assert_eq!(
        drive.token_assertions().len(),
        1,
        "a valid cached token must not trigger another exchange"
    );
    tokens.authorization(true).await.expect("token after forced refresh");
    assert_eq!(drive.token_assertions().len(), 2, "a forced refresh must perform a new exchange");
}

#[tokio::test]
async fn client_presents_the_exchanged_token_to_drive() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    drive.require_token("drive-access-token");
    let tokens = Arc::new(ServiceAccountTokens::from_json(&key_json(&drive.token_uri())).expect("usable key"));
    let client = DriveClient::with_token_provider(Arc::new(Shared(tokens)), drive.client_options()).expect("build client");

    let folder = client
        .ensure_folder(drive.drive_id(), "signed-in")
        .await
        .expect("a request with the exchanged token is accepted");
    assert!(drive.file(&folder).is_some(), "folder must exist in the fake");

    let anonymous = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("http client")
        .get(format!("{}/drive/v3/files/{}?supportsAllDrives=true", drive.base_url(), drive.drive_id()))
        .send()
        .await
        .expect("anonymous request");
    assert_eq!(anonymous.status().as_u16(), 401, "a request without a token is refused");
}

#[tokio::test]
async fn token_endpoint_failures_keep_the_oauth_reason_and_retry_class() {
    let drive = FakeDrive::start().await.expect("start fake drive");
    let tokens = ServiceAccountTokens::from_json(&key_json(&drive.token_uri())).expect("usable key");

    drive.fail_token_exchange(Some((400, "invalid_grant")));
    let err = tokens.authorization(false).await.expect_err("a rejected grant must fail");
    match &err {
        DriveError::Auth(reason) => assert!(reason.contains("invalid_grant"), "reason must name the OAuth error: {reason}"),
        other => panic!("expected Auth, got {other:?}"),
    }
    assert!(!err.is_retryable(), "a rejected grant is not retryable");

    drive.fail_token_exchange(Some((503, "temporarily_unavailable")));
    let err = tokens
        .authorization(false)
        .await
        .expect_err("an unavailable endpoint must fail");
    assert!(matches!(err, DriveError::Transient(503)), "got {err:?}");
    assert!(err.is_retryable(), "a 5xx from the token endpoint is retryable");

    drive.fail_token_exchange(None);
    tokens
        .authorization(false)
        .await
        .expect("the exchange recovers once the endpoint does");
}

#[test]
fn a_token_endpoint_without_https_is_refused() {
    let err = ServiceAccountTokens::from_json(&key_json("http://oauth.example.com/token"))
        .expect_err("a plain-HTTP token endpoint off loopback must be refused");
    assert!(matches!(err, DriveError::Auth(_)), "got {err:?}");
}
