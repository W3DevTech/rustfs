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

//! Drive layout and per-file metadata of backed-up objects.
//!
//! ```text
//! <Shared Drive or root folder>/rustfs-<deployment-id>/backup/<bucket>/<object file>
//! ```
//!
//! Identity is the Drive file ID; names are not unique. `appProperties` carry the lookup keys and
//! the public `properties` carry a compressed metadata blob, so a restore never depends on which
//! service account wrote the file and no sidecar file consumes a Shared Drive item.

use crate::error::BackupError;
use crate::storage::ObjectVersion;
use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use rustfs_gdrive_client::{DriveClient, DriveFile, FileMetadata, MAX_PROPERTIES, MAX_PROPERTY_BYTES, PropertyUpdate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Mutex;

pub const PROP_KIND: &str = "rfs_kind";
pub const PROP_BUCKET: &str = "rfs_b";
pub const PROP_KEY_HASH: &str = "rfs_kh";
pub const PROP_VERSION: &str = "rfs_v";
pub const PROP_ETAG: &str = "rfs_e";
/// Deployment that linked a tier file, so a restore never takes another cluster's transitioned data.
pub const PROP_DEPLOYMENT: &str = "rfs_dep";
/// Unix seconds at which the key was seen deleted; absent while the object exists.
pub const PROP_DELETED_AT: &str = "rfs_deleted_at";
pub const KIND_BACKUP: &str = "backup";
pub const KIND_TIER: &str = "tier";

const ROOT_PREFIX: &str = "rustfs-";
const BACKUP_FOLDER: &str = "backup";
/// Folder the Drive tier backend keeps its files under; it hangs directly from the base folder.
const TIER_FOLDER: &str = "tier";
/// Conservative ceiling on a Drive name; the documented limit is unknown.
const MAX_NAME_BYTES: usize = 255;

const BLOB_HEADER_KEY: &str = "m_h";
const BLOB_FORMAT: &str = "v1";
/// 3-byte key plus 120-byte value stays within the 124-byte property limit.
const BLOB_PIECE_BYTES: usize = 120;
/// One property slot is the header; the rest hold pieces.
const MAX_BLOB_PIECES: usize = MAX_PROPERTIES - 1;

/// Lowercase SHA-256 hex of an object key; the Drive lookup key (`rfs_kh`).
pub fn key_hash(key: &str) -> String {
    hex_simd::encode_to_string(Sha256::digest(key.as_bytes()), hex_simd::AsciiCase::Lower)
}

/// Injective file name for a key: `%` and `/` are escaped. A key that is not usable as a Drive
/// name (too long, control characters) falls back to its hash; the real key is in the blob.
pub fn drive_name(key: &str) -> String {
    let name = key.replace('%', "%25").replace('/', "%2F");
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.chars().any(char::is_control) {
        return key_hash(key);
    }
    name
}

/// Name of the folder a deployment's backup tree hangs from: `rustfs-<deployment-id>`.
pub fn deployment_folder_name(deployment_id: &str) -> String {
    format!("{ROOT_PREFIX}{deployment_id}")
}

/// Everything a restore needs besides the content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    #[serde(rename = "k")]
    pub key: String,
    #[serde(rename = "b")]
    pub bucket: String,
    #[serde(rename = "v", default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(rename = "e")]
    pub etag: String,
    #[serde(rename = "z", default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(rename = "t", default, skip_serializing_if = "Option::is_none")]
    pub mod_time_unix: Option<i64>,
    #[serde(rename = "c", default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(rename = "m", default, skip_serializing_if = "BTreeMap::is_empty")]
    pub user_metadata: BTreeMap<String, String>,
    #[serde(rename = "g", default, skip_serializing_if = "String::is_empty")]
    pub tags: String,
}

impl ObjectMeta {
    pub fn from_version(version: &ObjectVersion) -> Self {
        Self {
            key: version.key.clone(),
            bucket: version.bucket.clone(),
            version_id: version.version_id.clone(),
            etag: version.etag.clone(),
            size: version.size,
            mod_time_unix: version.mod_time_unix,
            content_type: version.content_type.clone(),
            user_metadata: version.user_metadata.clone(),
            tags: version.tags.clone(),
        }
    }
}

fn encode_blob(meta: &ObjectMeta) -> Result<BTreeMap<String, String>, BackupError> {
    let json = serde_json::to_vec(meta).map_err(|err| BackupError::MetadataTooLarge(err.to_string()))?;
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(&json)?;
    let packed = base64_simd::URL_SAFE_NO_PAD.encode_to_string(encoder.finish()?);
    let pieces: Vec<&str> = packed
        .as_bytes()
        .chunks(BLOB_PIECE_BYTES)
        // Base64 output is ASCII, so any byte chunk is valid UTF-8.
        .filter_map(|chunk| std::str::from_utf8(chunk).ok())
        .collect();
    if pieces.len() > MAX_BLOB_PIECES {
        return Err(BackupError::MetadataTooLarge(format!(
            "{} pieces needed, {MAX_BLOB_PIECES} available",
            pieces.len()
        )));
    }
    let mut props = BTreeMap::new();
    let digest = hex_simd::encode_to_string(Sha256::digest(packed.as_bytes()), hex_simd::AsciiCase::Lower);
    props.insert(BLOB_HEADER_KEY.to_string(), format!("{BLOB_FORMAT};{};{}", pieces.len(), &digest[..16]));
    for (index, piece) in pieces.iter().enumerate() {
        props.insert(format!("m{index:02}"), (*piece).to_string());
    }
    Ok(props)
}

/// Rebuild the metadata recorded by [`file_metadata`] from a Drive file's public properties.
pub fn decode_blob(properties: &BTreeMap<String, String>) -> Result<ObjectMeta, BackupError> {
    let bad = |what: &str| BackupError::Status(format!("metadata blob: {what}"));
    let header = properties.get(BLOB_HEADER_KEY).ok_or_else(|| bad("header missing"))?;
    let mut fields = header.split(';');
    let (Some(BLOB_FORMAT), Some(count), Some(digest), None) = (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(bad("header malformed"));
    };
    let count: usize = count.parse().map_err(|_| bad("piece count"))?;
    if count == 0 || count > MAX_BLOB_PIECES {
        return Err(bad("piece count out of range"));
    }
    let mut packed = String::new();
    for index in 0..count {
        packed.push_str(properties.get(&format!("m{index:02}")).ok_or_else(|| bad("piece missing"))?);
    }
    let expected = hex_simd::encode_to_string(Sha256::digest(packed.as_bytes()), hex_simd::AsciiCase::Lower);
    if !expected.starts_with(digest) {
        return Err(bad("digest mismatch"));
    }
    let compressed = base64_simd::URL_SAFE_NO_PAD
        .decode_to_vec(packed.as_bytes())
        .map_err(|_| bad("not base64"))?;
    let mut json = Vec::new();
    DeflateDecoder::new(compressed.as_slice())
        .read_to_end(&mut json)
        .map_err(|_| bad("not deflate data"))?;
    serde_json::from_slice(&json).map_err(|_| bad("not valid json"))
}

/// Drive metadata written with the content of `version`.
pub fn file_metadata(version: &ObjectVersion) -> Result<FileMetadata, BackupError> {
    let mut app_properties = BTreeMap::new();
    app_properties.insert(PROP_KIND.to_string(), KIND_BACKUP.to_string());
    app_properties.insert(PROP_KEY_HASH.to_string(), key_hash(&version.key));
    // Lookup aids: dropped when they do not fit, because the blob holds the authoritative copy.
    for (prop, value) in [
        (PROP_BUCKET, Some(version.bucket.as_str())),
        (PROP_VERSION, version.version_id.as_deref()),
        (PROP_ETAG, Some(version.etag.as_str())),
    ] {
        if let Some(value) = value.filter(|value| !value.is_empty() && prop.len() + value.len() <= MAX_PROPERTY_BYTES) {
            app_properties.insert(prop.to_string(), value.to_string());
        }
    }
    let modified_time = version
        .mod_time_unix
        .and_then(|secs| OffsetDateTime::from_unix_timestamp(secs).ok())
        .and_then(|time| time.format(&Rfc3339).ok());
    Ok(FileMetadata {
        app_properties,
        properties: encode_blob(&ObjectMeta::from_version(version))?,
        // The content type is kept in the blob only: a `google-apps` type would make Drive convert the upload.
        mime_type: None,
        modified_time,
        ..FileMetadata::default()
    })
}

/// Whether `file` is the live backup copy of `version`'s key. The file ID recorded in object metadata
/// is untrusted input; this check precedes every overwrite or trash of a recorded file.
pub fn owns(file: &DriveFile, bucket: &str, key: &str, bucket_folder: &str) -> bool {
    !file.trashed
        && !file.is_folder()
        && file.parents.iter().any(|parent| parent == bucket_folder)
        && file.app_properties.get(PROP_KIND).map(String::as_str) == Some(KIND_BACKUP)
        && file.app_properties.get(PROP_KEY_HASH).map(String::as_str) == Some(key_hash(key).as_str())
        && file.app_properties.get(PROP_BUCKET).is_none_or(|b| b == bucket)
}

/// When the backup copy was marked as belonging to a deleted object. An unparsable value counts as
/// unmarked, so the next sweep restarts the retention clock instead of trashing early.
pub fn deleted_at(file: &DriveFile) -> Option<u64> {
    file.app_properties.get(PROP_DELETED_AT)?.parse().ok()
}

pub fn mark_deleted_update(unix_ts: u64) -> PropertyUpdate {
    PropertyUpdate {
        app_properties: BTreeMap::from([(PROP_DELETED_AT.to_string(), Some(unix_ts.to_string()))]),
        properties: BTreeMap::new(),
    }
}

pub fn clear_deleted_update() -> PropertyUpdate {
    PropertyUpdate {
        app_properties: BTreeMap::from([(PROP_DELETED_AT.to_string(), None)]),
        properties: BTreeMap::new(),
    }
}

/// Restore metadata for the tier file of a transitioned version: the same blob a backup copy carries,
/// written to the file the ILM transition already owns, so no second copy and no sidecar is needed.
pub fn tier_link_update(version: &ObjectVersion, deployment_id: &str) -> Result<PropertyUpdate, BackupError> {
    // Provenance is a restore filter, so a value that cannot fit is left off and the file is then
    // never restored, rather than risking another deployment's data being taken for ours.
    let app_properties = if PROP_DEPLOYMENT.len() + deployment_id.len() <= MAX_PROPERTY_BYTES {
        BTreeMap::from([(PROP_DEPLOYMENT.to_string(), Some(deployment_id.to_string()))])
    } else {
        BTreeMap::new()
    };
    Ok(PropertyUpdate {
        app_properties,
        properties: encode_blob(&ObjectMeta::from_version(version))?
            .into_iter()
            .map(|(key, value)| (key, Some(value)))
            .collect(),
    })
}

/// Whether `file` is the live tier copy of `key`. Like [`owns`], this gates a write to a file whose
/// id came from object metadata. The tier backend records the key hash and bucket when it can, and a
/// recorded value must match.
pub fn owns_tier_file(file: &DriveFile, bucket: &str, key: &str) -> bool {
    !file.trashed
        && !file.is_folder()
        && file.app_properties.get(PROP_KIND).map(String::as_str) == Some(KIND_TIER)
        && file
            .app_properties
            .get(PROP_KEY_HASH)
            .is_none_or(|hash| *hash == key_hash(key))
        && file.app_properties.get(PROP_BUCKET).is_none_or(|b| b == bucket)
}

/// The earliest-created folder `name` under `parent`; Drive names are not unique and
/// [`DriveClient::ensure_folder`] converges on the same one.
async fn find_folder(client: &DriveClient, parent: &str, name: &str) -> Result<Option<String>, BackupError> {
    let mut folders: Vec<DriveFile> = client
        .find_by_name(parent, name)
        .await?
        .into_iter()
        .filter(DriveFile::is_folder)
        .collect();
    // RFC 3339 timestamps in one zone order lexicographically.
    folders.sort_by(|a, b| a.created_time.cmp(&b.created_time));
    Ok(folders.into_iter().next().map(|folder| folder.id))
}

/// Resolves and caches the Drive folder of each bucket.
pub struct DriveLayout {
    base_id: String,
    deployment_id: String,
    bucket_folders: Mutex<HashMap<String, String>>,
}

impl DriveLayout {
    /// `base_id` is the configured root folder, or the Shared Drive ID (its root folder).
    pub fn new(base_id: String, deployment_id: String) -> Self {
        Self {
            base_id,
            deployment_id,
            bucket_folders: Mutex::new(HashMap::new()),
        }
    }

    pub fn deployment_id(&self) -> &str {
        &self.deployment_id
    }

    /// The existing folder of `bucket`'s backup files, or `None` when this deployment never backed
    /// the bucket up. Unlike [`Self::bucket_folder`] this creates nothing.
    pub async fn find_bucket_folder(&self, client: &DriveClient, bucket: &str) -> Result<Option<String>, BackupError> {
        let mut parent = self.base_id.clone();
        for name in [
            deployment_folder_name(&self.deployment_id),
            BACKUP_FOLDER.to_string(),
            bucket.to_string(),
        ] {
            match find_folder(client, &parent, &name).await? {
                Some(id) => parent = id,
                None => return Ok(None),
            }
        }
        Ok(Some(parent))
    }

    /// The existing `tier` folder under the base folder, or `None` when no Drive tier ever wrote there.
    pub async fn find_tier_root(&self, client: &DriveClient) -> Result<Option<String>, BackupError> {
        find_folder(client, &self.base_id, TIER_FOLDER).await
    }

    pub async fn bucket_folder(&self, client: &DriveClient, bucket: &str) -> Result<String, BackupError> {
        // The guard is held across the folder calls on purpose: concurrent workers must not each create
        // the same folder chain. The calls are bounded by the client's request timeout and the result is cached.
        let mut cache = self.bucket_folders.lock().await;
        if let Some(id) = cache.get(bucket) {
            return Ok(id.clone());
        }
        let mut parent = self.base_id.clone();
        for name in [
            deployment_folder_name(&self.deployment_id),
            BACKUP_FOLDER.to_string(),
            bucket.to_string(),
        ] {
            parent = client.ensure_folder(&parent, &name).await?;
        }
        cache.insert(bucket.to_string(), parent.clone());
        Ok(parent)
    }

    /// Forget a cached folder after Drive reported it missing.
    pub async fn forget(&self, bucket: &str) {
        self.bucket_folders.lock().await.remove(bucket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::StatusRead;

    fn version(key: &str) -> ObjectVersion {
        ObjectVersion {
            bucket: "photos".into(),
            key: key.into(),
            version_id: Some("0f3a0c3e-85b0-4a9e-9b4a-0d3b2e1f6a77".into()),
            etag: "d41d8cd98f00b204e9800998ecf8427e".into(),
            size: Some(42),
            mod_time_unix: Some(1_700_000_000),
            content_type: Some("image/jpeg".into()),
            user_metadata: BTreeMap::from([("x-amz-meta-owner".to_string(), "ada".to_string())]),
            tags: "a=b".into(),
            delete_marker: false,
            transitioned: false,
            tier_remote_version: None,
            ssec: false,
            status: StatusRead::Missing,
        }
    }

    #[test]
    fn names_escape_separators_and_fall_back_to_the_hash() {
        assert_eq!(drive_name("a/b%c.txt"), "a%2Fb%25c.txt");
        assert_eq!(drive_name(&"k".repeat(300)), key_hash(&"k".repeat(300)));
        assert_eq!(drive_name("bad\u{7}name"), key_hash("bad\u{7}name"));
    }

    #[test]
    fn key_hash_is_lowercase_sha256_hex() {
        assert_eq!(key_hash("").len(), 64);
        assert_eq!(key_hash("photos/cat.jpg"), key_hash("photos/cat.jpg"));
        assert_ne!(key_hash("a"), key_hash("b"));
        assert!(
            key_hash("x")
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
    }

    #[test]
    fn blob_round_trips_a_long_key_and_metadata() {
        let long_key = format!("{}/{}", "deep".repeat(100), "x".repeat(600));
        let original = version(&long_key);
        let meta = file_metadata(&original).expect("build file metadata");
        for (key, value) in meta.properties.iter().chain(meta.app_properties.iter()) {
            assert!(key.len() + value.len() <= MAX_PROPERTY_BYTES, "{key} exceeds the property limit");
        }
        assert!(meta.properties.len() <= MAX_PROPERTIES);
        let decoded = decode_blob(&meta.properties).expect("decode blob");
        assert_eq!(decoded, ObjectMeta::from_version(&original));
        assert_eq!(meta.app_properties.get(PROP_KEY_HASH), Some(&key_hash(&long_key)));
        assert_eq!(meta.modified_time.as_deref(), Some("2023-11-14T22:13:20Z"));
    }

    #[test]
    fn oversized_metadata_fails_instead_of_truncating() {
        let mut big = version("k");
        // High-entropy values do not compress, so the blob cannot fit in the property slots.
        for i in 0..200u64 {
            big.user_metadata
                .insert(format!("x-amz-meta-field{i:03}"), format!("{:x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        }
        assert!(matches!(file_metadata(&big), Err(BackupError::MetadataTooLarge(_))));
    }

    #[test]
    fn decode_detects_truncation_and_tampering() {
        let meta = file_metadata(&version("k")).expect("build file metadata");

        let mut missing_piece = meta.properties.clone();
        missing_piece.remove("m00");
        assert!(decode_blob(&missing_piece).is_err());

        let mut tampered = meta.properties;
        tampered.insert("m00".to_string(), "AAAA".to_string());
        assert!(decode_blob(&tampered).is_err());

        assert!(decode_blob(&BTreeMap::new()).is_err());
    }

    #[test]
    fn tier_files_are_recognized_by_kind_key_hash_and_bucket() {
        let v = version("a/b");
        let tier_file = |props: &[(&str, String)]| DriveFile {
            id: "t1".into(),
            app_properties: props.iter().map(|(k, v)| ((*k).to_string(), v.clone())).collect(),
            ..DriveFile::default()
        };
        let kind = (PROP_KIND, KIND_TIER.to_string());
        let hash = (PROP_KEY_HASH, key_hash("a/b"));
        assert!(owns_tier_file(
            &tier_file(&[kind.clone(), hash.clone(), (PROP_BUCKET, "photos".into())]),
            "photos",
            "a/b"
        ));
        assert!(
            owns_tier_file(&tier_file(std::slice::from_ref(&kind)), "photos", "a/b"),
            "provenance is optional"
        );
        assert!(!owns_tier_file(
            &tier_file(&[kind.clone(), (PROP_KEY_HASH, key_hash("other"))]),
            "photos",
            "a/b"
        ));
        assert!(!owns_tier_file(
            &tier_file(&[kind.clone(), (PROP_BUCKET, "videos".into())]),
            "photos",
            "a/b"
        ));
        assert!(!owns_tier_file(&tier_file(&[(PROP_KIND, KIND_BACKUP.to_string())]), "photos", "a/b"));
        assert!(!owns_tier_file(&tier_file(&[]), "photos", "a/b"), "a file without a kind is not ours");
        let mut trashed = tier_file(&[kind]);
        trashed.trashed = true;
        assert!(!owns_tier_file(&trashed, "photos", "a/b"));

        let update = tier_link_update(&v, "dep-1").expect("tier link update");
        assert_eq!(update.app_properties.get(PROP_DEPLOYMENT), Some(&Some("dep-1".to_string())));
        let blob: BTreeMap<String, String> = update
            .properties
            .into_iter()
            .map(|(key, value)| (key, value.expect("every entry is a value")))
            .collect();
        assert_eq!(decode_blob(&blob).expect("decode"), ObjectMeta::from_version(&v));
    }

    #[test]
    fn ownership_requires_kind_hash_bucket_parent_and_liveness() {
        let v = version("a/b");
        let meta = file_metadata(&v).expect("build file metadata");
        let file = DriveFile {
            id: "f1".into(),
            parents: vec!["folder".into()],
            app_properties: meta.app_properties,
            ..DriveFile::default()
        };
        assert!(owns(&file, "photos", "a/b", "folder"));
        assert!(!owns(&file, "photos", "a/other", "folder"), "another key's hash");
        assert!(!owns(&file, "videos", "a/b", "folder"), "another bucket");
        assert!(!owns(&file, "photos", "a/b", "elsewhere"), "outside the bucket folder");
        let mut trashed = file.clone();
        trashed.trashed = true;
        assert!(!owns(&trashed, "photos", "a/b", "folder"));
        let mut foreign = file;
        foreign.app_properties.insert(PROP_KIND.into(), "tier".into());
        assert!(!owns(&foreign, "photos", "a/b", "folder"), "a tier file is never a backup copy");
    }
}
