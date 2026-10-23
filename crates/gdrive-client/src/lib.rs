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

//! Google Drive API v3 client for RustFS.
//!
//! Leaf crate: it depends on no other RustFS crate. It authenticates as a service account
//! (scope `drive`), addresses Shared Drives (`supportsAllDrives=true` on every call), uploads
//! with resumable sessions, and classifies Drive errors into the actions callers take.
//!
//! Enable the `test-util` feature for [`fake_drive::FakeDrive`], an in-process Drive fake with
//! fault injection and a request journal.

mod auth;
mod client;
mod download;
mod error;
#[cfg(feature = "test-util")]
pub mod fake_drive;
mod options;
mod query;
mod types;
mod upload;

pub use auth::{DRIVE_SCOPE, ServiceAccountTokens, StaticToken, TokenProvider};
pub use client::{DriveClient, FolderId};
pub use download::DriveReader;
pub use error::DriveError;
pub use options::{CHUNK_GRANULARITY, DriveClientOptions};
pub use types::{
    DriveFile, FOLDER_MIME_TYPE, FileMetadata, FilePage, MAX_APP_PROPERTIES, MAX_PROPERTIES, MAX_PROPERTY_BYTES, PropertyUpdate,
};
