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

//! Google Drive warm backend for ILM tiering.
//!
//! Tiered objects are files in `<folder or Shared Drive root>/tier/<tier name>/<prefix segments>/`.
//! Drive file names are not unique and keys may contain `/`, so the file *ID* is the remote
//! version: it is never empty, and every operation that takes one re-checks that the file sits in
//! this tier's folder under this object's name before reading or trashing it.

use std::collections::{BTreeMap, HashMap};
use std::io::{Cursor, Error, ErrorKind};

use rustfs_gdrive_client::{DriveClient, DriveClientOptions, DriveError, DriveFile, FileMetadata, MAX_PROPERTY_BYTES};
use rustfs_s3_client::transition_api::{ObjectReader, ReadCloser, ReaderImpl};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::OnceCell;

use crate::services::tier::{
    tier_config::{TierGDrive, is_drive_id},
    warm_backend::{
        TRANSITION_SOURCE_BUCKET_SUFFIX, TRANSITION_SOURCE_VERSION_ID_SUFFIX, TransitionCandidateProbe, WarmBackend,
        WarmBackendGetOpts, remote_access_denied_error, remote_object_missing_error,
    },
};

const PROP_KIND: &str = "rfs_kind";
const PROP_KEY_HASH: &str = "rfs_kh";
/// Source bucket and version of the transitioned object, so a DR scan can map a tier file back.
const PROP_BUCKET: &str = "rfs_b";
const PROP_VERSION: &str = "rfs_v";
const PROP_TIER: &str = "rfs_tier";
const KIND_TIER: &str = "tier";
/// Root folder under the configured parent that holds every tier.
const TIER_ROOT_FOLDER: &str = "tier";
/// Conservative ceiling on a Drive file or folder name (the documented limit is unknown).
const MAX_NAME_BYTES: usize = 255;

pub struct WarmBackendGDrive {
    client: DriveClient,
    tier: String,
    /// Folder (or Shared Drive root) the tier subtree hangs from.
    base_id: String,
    /// Folder names below `base_id`: `tier`, the tier name, then the prefix segments.
    path: Vec<String>,
    /// Resolved lazily so loading a tier configuration never needs the network.
    folder: OnceCell<String>,
}

fn validate_folder_name(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "Google Drive folder names must be 1-255 bytes without control characters",
        ));
    }
    Ok(())
}

/// Injective file name for a tier object: `%` and `/` are escaped because Drive does not
/// document that `/` is accepted in names.
fn drive_name(object: &str) -> Result<String, Error> {
    let name = object.replace('%', "%25").replace('/', "%2F");
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "tier object name is not usable as a Google Drive file name",
        ));
    }
    Ok(name)
}

fn drive_error_to_io(err: DriveError) -> Error {
    match err {
        DriveError::NotFound => remote_object_missing_error("NoSuchKey: the Google Drive file does not exist"),
        DriveError::Auth(_) => remote_access_denied_error("Google Drive rejected the service account credentials or permissions"),
        other => Error::other(other),
    }
}

fn is_not_found(err: &DriveError) -> bool {
    matches!(err, DriveError::NotFound)
}

fn file_metadata(tier: &str, meta: &HashMap<String, String>) -> FileMetadata {
    let mut app_properties = BTreeMap::new();
    app_properties.insert(PROP_KIND.to_string(), KIND_TIER.to_string());
    if PROP_TIER.len() + tier.len() <= MAX_PROPERTY_BYTES {
        app_properties.insert(PROP_TIER.to_string(), tier.to_string());
    }
    if let Some(key) = meta.get("name").filter(|key| !key.is_empty()) {
        app_properties.insert(
            PROP_KEY_HASH.to_string(),
            hex_simd::encode_to_string(Sha256::digest(key.as_bytes()), hex_simd::AsciiCase::Lower),
        );
    }
    for (prop, suffix) in [
        (PROP_BUCKET, TRANSITION_SOURCE_BUCKET_SUFFIX),
        (PROP_VERSION, TRANSITION_SOURCE_VERSION_ID_SUFFIX),
    ] {
        // A value that cannot fit is dropped: provenance is a recovery aid, not a reason to fail a transition.
        if let Some(value) = rustfs_utils::http::metadata_compat::get_str(meta, suffix)
            .filter(|value| !value.is_empty() && prop.len() + value.len() <= MAX_PROPERTY_BYTES)
        {
            app_properties.insert(prop.to_string(), value);
        }
    }
    FileMetadata {
        app_properties,
        // The stored bytes are opaque. A caller-supplied content type could be a `google-apps`
        // type that makes Drive convert or reinterpret the upload, so it is never forwarded.
        mime_type: None,
        ..Default::default()
    }
}

impl WarmBackendGDrive {
    pub async fn new(conf: &TierGDrive, tier: &str) -> Result<Self, Error> {
        if conf.creds.is_empty() {
            return Err(Error::other("Google Drive service account credentials are required"));
        }
        let options = DriveClientOptions {
            shared_drive_id: Some(conf.shared_drive_id.clone()),
            ..DriveClientOptions::default()
        };
        let client = DriveClient::from_service_account_json(&conf.creds, options).map_err(drive_error_to_io)?;
        Self::from_client(client, conf, tier)
    }

    pub(crate) fn from_client(client: DriveClient, conf: &TierGDrive, tier: &str) -> Result<Self, Error> {
        if !is_drive_id(&conf.shared_drive_id) {
            return Err(Error::new(ErrorKind::InvalidInput, "a valid Google Drive Shared Drive ID is required"));
        }
        if !conf.folder_id.is_empty() && !is_drive_id(&conf.folder_id) {
            return Err(Error::new(ErrorKind::InvalidInput, "the Google Drive folder ID is not valid"));
        }
        let mut path = vec![TIER_ROOT_FOLDER.to_string(), tier.to_string()];
        path.extend(
            conf.prefix
                .split('/')
                .filter(|segment| !segment.is_empty())
                .map(str::to_string),
        );
        for segment in &path {
            validate_folder_name(segment)?;
        }
        Ok(Self {
            client,
            tier: tier.to_string(),
            base_id: if conf.folder_id.is_empty() {
                conf.shared_drive_id.clone()
            } else {
                conf.folder_id.clone()
            },
            path,
            folder: OnceCell::new(),
        })
    }

    async fn folder(&self) -> Result<&str, Error> {
        self.folder
            .get_or_try_init(|| async {
                let mut parent = self.base_id.clone();
                for segment in &self.path {
                    parent = self.client.ensure_folder(&parent, segment).await.map_err(drive_error_to_io)?;
                }
                Ok::<_, Error>(parent)
            })
            .await
            .map(String::as_str)
    }

    /// Non-folder files named for `object` in the tier folder.
    async fn files_named(&self, object: &str) -> Result<Vec<DriveFile>, Error> {
        let folder = self.folder().await?;
        let mut files = self
            .client
            .find_by_name(folder, &drive_name(object)?)
            .await
            .map_err(drive_error_to_io)?;
        files.retain(|file| !file.is_folder());
        Ok(files)
    }

    /// Fetch `file_id` and confirm it is this object's live file in this tier folder.
    ///
    /// The ID comes from stored metadata, so it is untrusted: a corrupt or forged value must not
    /// make the service account read or trash an unrelated file it can reach.
    async fn tier_file(&self, object: &str, file_id: &str) -> Result<Option<DriveFile>, Error> {
        if !is_drive_id(file_id) {
            return Err(Error::new(ErrorKind::InvalidData, "Google Drive remote version is not a valid file ID"));
        }
        let folder = self.folder().await?;
        let file = match self.client.get(file_id).await {
            Ok(file) => file,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) => return Err(drive_error_to_io(err)),
        };
        if file.trashed {
            return Ok(None);
        }
        if file.is_folder() || file.name != drive_name(object)? || !file.parents.iter().any(|parent| parent == folder) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Google Drive file is not the stored object of this tier",
            ));
        }
        Ok(Some(file))
    }

    /// Resolve the file for a GET: by ID when the version is known, else by unique name.
    async fn resolve_for_read(&self, object: &str, rv: &str) -> Result<DriveFile, Error> {
        if !rv.is_empty() {
            return self
                .tier_file(object, rv)
                .await?
                .ok_or_else(|| drive_error_to_io(DriveError::NotFound));
        }
        let mut files = self.files_named(object).await?;
        match files.len() {
            0 => Err(drive_error_to_io(DriveError::NotFound)),
            1 => Ok(files.remove(0)),
            _ => Err(Error::new(
                ErrorKind::InvalidData,
                "multiple Google Drive files match the tier object; a remote version is required",
            )),
        }
    }
}

#[async_trait::async_trait]
impl WarmBackend for WarmBackendGDrive {
    async fn validate(&self) -> Result<(), Error> {
        let parent = self.client.get(&self.base_id).await.map_err(drive_error_to_io)?;
        if parent.trashed || !parent.is_folder() {
            return Err(Error::new(ErrorKind::InvalidInput, "the Google Drive parent is not a usable folder"));
        }
        Ok(())
    }

    fn validate_remote_version_id(&self, remote_version_id: &str) -> Result<(), Error> {
        // An empty version would make GET and DELETE fall back to a name lookup, so it is never valid.
        if is_drive_id(remote_version_id) {
            Ok(())
        } else {
            Err(Error::new(ErrorKind::InvalidData, "Google Drive remote version is not a valid file ID"))
        }
    }

    fn returns_opaque_remote_versions(&self) -> bool {
        // The remote version is always a Drive file ID, never a UUID.
        true
    }

    async fn put(&self, object: &str, r: ReaderImpl, length: i64) -> Result<String, Error> {
        self.put_with_meta(object, r, length, HashMap::new()).await
    }

    async fn put_with_meta(
        &self,
        object: &str,
        r: ReaderImpl,
        length: i64,
        meta: HashMap<String, String>,
    ) -> Result<String, Error> {
        let size = u64::try_from(length).map_err(|_| Error::new(ErrorKind::InvalidInput, "negative object length"))?;
        let name = drive_name(object)?;
        let reader = match r {
            ReaderImpl::Body(body) => {
                if u64::try_from(body.len()).ok() != Some(size) {
                    return Err(Error::new(ErrorKind::InvalidInput, "body length differs from the declared length"));
                }
                ObjectReader::new(Cursor::new(body))
            }
            ReaderImpl::ObjectBody(reader) => reader,
        };
        let folder = self.folder().await?;
        let file = self
            .client
            .upload(folder, &name, size, reader, &file_metadata(&self.tier, &meta))
            .await
            .map_err(drive_error_to_io)?;
        if !is_drive_id(&file.id) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Google Drive returned an unusable file ID for the upload",
            ));
        }
        Ok(file.id)
    }

    async fn get(&self, object: &str, rv: &str, opts: WarmBackendGetOpts) -> Result<ReadCloser, Error> {
        let file = self.resolve_for_read(object, rv).await?;
        let size = file
            .size
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "Google Drive did not report the stored size"))?;

        let (range, expected) = if opts.start_offset >= 0 && opts.length > 0 {
            let start = u64::try_from(opts.start_offset).map_err(|_| Error::new(ErrorKind::InvalidInput, "invalid range"))?;
            let count = u64::try_from(opts.length).map_err(|_| Error::new(ErrorKind::InvalidInput, "invalid range"))?;
            let end = start
                .checked_add(count - 1)
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "invalid range: end offset overflow"))?;
            if size == 0 {
                return Ok(ReadCloser::new(Cursor::new(Vec::new())));
            }
            if start >= size {
                return Err(Error::new(ErrorKind::InvalidInput, "invalid range: start is beyond the stored object"));
            }
            let end = end.min(size - 1);
            (Some((start, Some(end))), end - start + 1)
        } else {
            (None, size)
        };
        if expected == 0 {
            return Ok(ReadCloser::new(Cursor::new(Vec::new())));
        }

        let capacity =
            usize::try_from(expected).map_err(|_| Error::new(ErrorKind::InvalidInput, "object does not fit in memory"))?;
        let mut reader = self.client.download(&file.id, range).await.map_err(drive_error_to_io)?;
        let mut contents = Vec::with_capacity(capacity);
        // `take` bounds the buffer even if the server sends more than it declared.
        (&mut reader).take(expected).read_to_end(&mut contents).await?;
        if contents.len() != capacity {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "Google Drive returned fewer bytes than the stored object length",
            ));
        }
        Ok(ReadCloser::new(Cursor::new(contents)))
    }

    async fn remove(&self, object: &str, rv: &str) -> Result<(), Error> {
        // Trash rather than delete: a Shared Drive keeps trashed files restorable for 30 days.
        let targets = if rv.is_empty() {
            self.files_named(object).await?
        } else {
            self.tier_file(object, rv).await?.into_iter().collect()
        };
        for file in targets {
            match self.client.trash(&file.id).await {
                Ok(_) => {}
                Err(err) if is_not_found(&err) => {}
                Err(err) => return Err(drive_error_to_io(err)),
            }
        }
        Ok(())
    }

    async fn probe_transition_candidate(&self, object: &str) -> Result<TransitionCandidateProbe, Error> {
        let mut files = self.files_named(object).await?;
        Ok(match files.len() {
            0 => TransitionCandidateProbe::Missing,
            1 => TransitionCandidateProbe::VersionedPresent(files.remove(0).id),
            _ => TransitionCandidateProbe::Ambiguous,
        })
    }

    async fn in_use(&self) -> Result<bool, Error> {
        let folder = self.folder().await?;
        let page = self.client.list_children(folder, None).await.map_err(drive_error_to_io)?;
        Ok(!page.files.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::tier::warm_backend::{WarmBackendImpl, check_warm_backend};
    use bytes::Bytes;
    use rustfs_gdrive_client::fake_drive::{FakeDrive, FakeOp, Fault, FaultKind};
    use rustfs_s3_client::api_error_response::ErrorResponse;
    use tokio::io::AsyncReadExt;

    const TIER: &str = "COLD-DRIVE";

    fn conf(drive: &FakeDrive, prefix: &str) -> TierGDrive {
        TierGDrive {
            name: TIER.to_string(),
            creds: String::new(),
            shared_drive_id: drive.drive_id().to_string(),
            folder_id: String::new(),
            prefix: prefix.to_string(),
        }
    }

    fn backend(drive: &FakeDrive, prefix: &str) -> WarmBackendGDrive {
        WarmBackendGDrive::from_client(drive.client().expect("fake drive client"), &conf(drive, prefix), TIER)
            .expect("backend over the fake drive")
    }

    fn pattern(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| u8::try_from((i * 31 + 7) % 251).expect("value below 251 fits in u8"))
            .collect()
    }

    async fn put(backend: &WarmBackendGDrive, object: &str, data: &[u8]) -> String {
        backend
            .put(
                object,
                ReaderImpl::Body(Bytes::copy_from_slice(data)),
                i64::try_from(data.len()).expect("test length fits in i64"),
            )
            .await
            .expect("put to the fake drive")
    }

    async fn read(backend: &WarmBackendGDrive, object: &str, rv: &str, start: i64, length: i64) -> Result<Vec<u8>, Error> {
        let mut reader = backend
            .get(
                object,
                rv,
                WarmBackendGetOpts {
                    start_offset: start,
                    length,
                },
            )
            .await?;
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await?;
        Ok(out)
    }

    #[tokio::test]
    async fn drive_tier_declares_opaque_remote_versions() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        assert!(
            backend(&drive, "").returns_opaque_remote_versions(),
            "Drive file IDs are opaque, so transitions must check the fleet gate before uploading"
        );
    }

    #[tokio::test]
    async fn put_returns_the_file_id_and_stores_the_object_in_the_tier_folder() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "cold/archive/");
        let data = pattern(300 * 1024);
        let object = "ab/cd/0f7f6a1e-5c2b-4a52-9d7e-3f1d2c4b5a69";

        let mut meta = HashMap::new();
        meta.insert("name".to_string(), "photos/2024/cat.jpg".to_string());
        meta.insert("content-type".to_string(), "application/vnd.google-apps.folder".to_string());
        rustfs_utils::http::metadata_compat::insert_str(&mut meta, TRANSITION_SOURCE_BUCKET_SUFFIX, "photos".to_string());
        rustfs_utils::http::metadata_compat::insert_str(
            &mut meta,
            TRANSITION_SOURCE_VERSION_ID_SUFFIX,
            "0f7f6a1e-5c2b-4a52-9d7e-3f1d2c4b5a69".to_string(),
        );
        let rv = backend
            .put_with_meta(
                object,
                ReaderImpl::Body(Bytes::from(data.clone())),
                i64::try_from(data.len()).expect("length fits"),
                meta,
            )
            .await
            .expect("resumable put to the fake drive");

        assert!(!rv.is_empty(), "the remote version must never be empty");
        let stored = drive.file(&rv).expect("the returned version is the Drive file ID");
        assert_eq!(stored.content.as_ref(), data.as_slice());
        assert_eq!(stored.name, "ab%2Fcd%2F0f7f6a1e-5c2b-4a52-9d7e-3f1d2c4b5a69");
        assert_eq!(stored.mime_type, "application/octet-stream", "a caller content type must not reach Drive");
        assert_eq!(stored.app_properties.get(PROP_KIND).map(String::as_str), Some("tier"));
        assert_eq!(stored.app_properties.get(PROP_TIER).map(String::as_str), Some(TIER));
        assert_eq!(stored.app_properties.get(PROP_BUCKET).map(String::as_str), Some("photos"));
        assert_eq!(
            stored.app_properties.get(PROP_VERSION).map(String::as_str),
            Some("0f7f6a1e-5c2b-4a52-9d7e-3f1d2c4b5a69")
        );
        assert_eq!(
            stored.app_properties.get(PROP_KEY_HASH).map(String::as_str),
            Some(hex_simd::encode_to_string(Sha256::digest(b"photos/2024/cat.jpg"), hex_simd::AsciiCase::Lower).as_str())
        );

        // tier/<name>/cold/archive below the Shared Drive root.
        let mut parent = stored.parents.first().cloned().expect("file has a parent");
        let mut names = Vec::new();
        while parent != drive.drive_id() {
            let folder = drive.file(&parent).expect("parent folder exists");
            names.push(folder.name);
            parent = folder.parents.first().cloned().expect("folder has a parent");
        }
        names.reverse();
        assert_eq!(names, ["tier", TIER, "cold", "archive"]);
    }

    #[test]
    fn provenance_properties_are_optional_and_bounded() {
        let none = file_metadata(TIER, &HashMap::new());
        assert!(!none.app_properties.contains_key(PROP_BUCKET));
        assert!(!none.app_properties.contains_key(PROP_VERSION));

        let mut meta = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut meta,
            TRANSITION_SOURCE_BUCKET_SUFFIX,
            "b".repeat(MAX_PROPERTY_BYTES),
        );
        rustfs_utils::http::metadata_compat::insert_str(&mut meta, TRANSITION_SOURCE_VERSION_ID_SUFFIX, String::new());
        let bounded = file_metadata(TIER, &meta);
        assert!(
            !bounded.app_properties.contains_key(PROP_BUCKET) && !bounded.app_properties.contains_key(PROP_VERSION),
            "an oversized or empty provenance value must be dropped rather than fail the upload"
        );
        assert_eq!(bounded.app_properties.get(PROP_KIND).map(String::as_str), Some(KIND_TIER));
    }

    #[tokio::test]
    async fn get_returns_whole_object_and_exact_ranges() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        let data = pattern(10_000);
        let rv = put(&backend, "obj", &data).await;

        assert_eq!(read(&backend, "obj", &rv, 0, 0).await.expect("full get"), data);
        assert_eq!(read(&backend, "obj", &rv, -1, -1).await.expect("full get"), data);
        assert_eq!(read(&backend, "obj", &rv, 100, 50).await.expect("range get"), data[100..150]);
        assert_eq!(
            read(&backend, "obj", &rv, 9_990, 100)
                .await
                .expect("range past the end is clamped"),
            data[9_990..]
        );
        let err = read(&backend, "obj", &rv, 10_000, 1)
            .await
            .expect_err("a range starting past the end must fail");
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn empty_objects_round_trip_and_tolerate_probe_ranges() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        let rv = put(&backend, "empty", b"").await;

        assert!(!rv.is_empty());
        assert!(read(&backend, "empty", &rv, 0, 0).await.expect("full get").is_empty());
        assert!(read(&backend, "empty", &rv, 0, 1).await.expect("probe range").is_empty());
        assert_eq!(
            backend
                .probe_transition_version("empty", &rv)
                .await
                .expect("exact probe of an empty file"),
            TransitionCandidateProbe::VersionedPresent(rv.clone())
        );
    }

    #[tokio::test]
    async fn get_without_a_version_resolves_by_unique_name() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        let rv = put(&backend, "legacy", b"payload").await;

        assert_eq!(read(&backend, "legacy", "", 0, 0).await.expect("get by name"), b"payload");

        let folder = backend.folder().await.expect("tier folder").to_string();
        drive.seed_file(&folder, "legacy", b"dup");
        let err = read(&backend, "legacy", "", 0, 0)
            .await
            .expect_err("duplicate names are ambiguous");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert_eq!(
            read(&backend, "legacy", &rv, 0, 0)
                .await
                .expect("an exact version still resolves"),
            b"payload"
        );
    }

    #[tokio::test]
    async fn remove_trashes_the_file_and_is_idempotent() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        let rv = put(&backend, "gone", b"bytes").await;

        backend.remove("gone", &rv).await.expect("remove trashes the file");
        assert!(drive.file(&rv).expect("trashed file is kept").trashed);
        assert_eq!(
            backend.probe_transition_candidate("gone").await.expect("probe after remove"),
            TransitionCandidateProbe::Missing
        );
        let err = read(&backend, "gone", &rv, 0, 0)
            .await
            .expect_err("a trashed object must read as missing");
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(err.to_string().contains("NoSuchKey"));
        assert_eq!(
            backend.probe_transition_version("gone", &rv).await.expect("exact probe"),
            TransitionCandidateProbe::Missing
        );

        backend.remove("gone", &rv).await.expect("removing a trashed file succeeds");
        backend
            .remove_exact("gone", &rv)
            .await
            .expect("an exact remove of a trashed file succeeds");
        backend
            .remove("never-existed", "")
            .await
            .expect("removing an unknown name succeeds");
    }

    #[tokio::test]
    async fn remove_without_a_version_trashes_every_named_file() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        let first = put(&backend, "dup", b"one").await;
        let folder = backend.folder().await.expect("tier folder").to_string();
        let second = drive.seed_file(&folder, "dup", b"two");

        backend.remove("dup", "").await.expect("remove by name");
        assert!(drive.file(&first).expect("first kept").trashed);
        assert!(drive.file(&second).expect("second kept").trashed);
    }

    #[tokio::test]
    async fn a_version_outside_the_tier_folder_is_never_read_or_trashed() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        put(&backend, "mine", b"mine").await;
        let foreign = drive.seed_file(drive.drive_id(), "mine", b"secret");

        let err = read(&backend, "mine", &foreign, 0, 0)
            .await
            .expect_err("foreign file must not be read");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        let err = backend
            .remove("mine", &foreign)
            .await
            .expect_err("foreign file must not be trashed");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(!drive.file(&foreign).expect("foreign file kept").trashed);

        let own = put(&backend, "other-name", b"x").await;
        let err = read(&backend, "mine", &own, 0, 0)
            .await
            .expect_err("a file stored under another name must not satisfy this object");
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        let err = backend
            .remove("mine", "../etc")
            .await
            .expect_err("malformed IDs are rejected");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn candidate_probe_reports_missing_single_and_ambiguous() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");

        assert_eq!(
            backend.probe_transition_candidate("cand").await.expect("probe"),
            TransitionCandidateProbe::Missing
        );
        let rv = put(&backend, "cand", b"1").await;
        assert_eq!(
            backend.probe_transition_candidate("cand").await.expect("probe"),
            TransitionCandidateProbe::VersionedPresent(rv)
        );
        let folder = backend.folder().await.expect("tier folder").to_string();
        drive.seed_file(&folder, "cand", b"2");
        assert_eq!(
            backend.probe_transition_candidate("cand").await.expect("probe"),
            TransitionCandidateProbe::Ambiguous
        );
    }

    #[tokio::test]
    async fn in_use_reflects_folder_contents() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");

        assert!(!backend.in_use().await.expect("empty tier folder"));
        let rv = put(&backend, "occupied", b"1").await;
        assert!(backend.in_use().await.expect("tier folder with a file"));
        backend.remove("occupied", &rv).await.expect("trash the file");
        assert!(!backend.in_use().await.expect("trashed files do not count"));
    }

    #[tokio::test]
    async fn validate_checks_the_parent_and_rejects_non_folders() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        backend(&drive, "")
            .validate()
            .await
            .expect("the Shared Drive root is a valid parent");

        let file = drive.seed_file(drive.drive_id(), "not-a-folder", b"x");
        let mut bad = conf(&drive, "");
        bad.folder_id = file;
        let err = WarmBackendGDrive::from_client(drive.client().expect("client"), &bad, TIER)
            .expect("construction does not touch the network")
            .validate()
            .await
            .expect_err("a plain file cannot be the tier parent");
        assert_eq!(err.kind(), ErrorKind::InvalidInput);

        let mut missing = conf(&drive, "");
        missing.folder_id = "doesNotExist".to_string();
        let err = WarmBackendGDrive::from_client(drive.client().expect("client"), &missing, TIER)
            .expect("construction does not touch the network")
            .validate()
            .await
            .expect_err("a missing folder is rejected");
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn remote_versions_must_be_nonempty_drive_file_ids() {
        let client = rustfs_gdrive_client::DriveClient::with_token_provider(
            std::sync::Arc::new(rustfs_gdrive_client::StaticToken::new("t").expect("token")),
            DriveClientOptions::default(),
        )
        .expect("client");
        let backend = WarmBackendGDrive::from_client(
            client,
            &TierGDrive {
                shared_drive_id: "0Adrive".to_string(),
                ..Default::default()
            },
            TIER,
        )
        .expect("backend");

        backend
            .validate_remote_version_id("1AbC_dEf-123")
            .expect("a Drive file ID is valid");
        for bad in ["", "a b", "x/y", "../up", "é", &"a".repeat(129)] {
            assert!(backend.validate_remote_version_id(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[tokio::test]
    async fn construction_rejects_unusable_configuration() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let client = || drive.client().expect("client");

        let mut no_drive = conf(&drive, "");
        no_drive.shared_drive_id.clear();
        assert!(WarmBackendGDrive::from_client(client(), &no_drive, TIER).is_err());

        let mut bad_folder = conf(&drive, "");
        bad_folder.folder_id = "a/b".to_string();
        assert!(WarmBackendGDrive::from_client(client(), &bad_folder, TIER).is_err());

        let bad_prefix = conf(&drive, "ok/\u{7}bell");
        assert!(WarmBackendGDrive::from_client(client(), &bad_prefix, TIER).is_err());

        let err = WarmBackendGDrive::new(&conf(&drive, ""), TIER)
            .await
            .map(|_| ())
            .expect_err("empty credentials are rejected");
        assert!(!err.to_string().is_empty());
    }

    #[tokio::test]
    async fn invalid_service_account_json_does_not_echo_the_key() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let mut config = conf(&drive, "");
        config.creds = r#"{"type":"service_account","private_key":"super-secret-key-material"}"#.to_string();

        let err = WarmBackendGDrive::new(&config, TIER)
            .await
            .map(|_| ())
            .expect_err("an unusable key is rejected");
        assert!(!err.to_string().contains("super-secret-key-material"));
        assert!(!format!("{err:?}").contains("super-secret-key-material"));
    }

    #[tokio::test]
    async fn put_rejects_a_body_that_differs_from_the_declared_length() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");

        let err = backend
            .put("short", ReaderImpl::Body(Bytes::from_static(b"abc")), 4)
            .await
            .expect_err("a length mismatch must fail before upload");
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        let err = backend
            .put("negative", ReaderImpl::Body(Bytes::new()), -1)
            .await
            .expect_err("a negative length must fail");
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(
            drive
                .files()
                .iter()
                .all(|file| file.mime_type == rustfs_gdrive_client::FOLDER_MIME_TYPE)
        );
    }

    #[tokio::test]
    async fn a_drive_outage_during_put_leaves_no_file_behind() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        drive.inject(Fault::new(
            FakeOp::UploadSimple,
            u32::MAX,
            FaultKind::Status {
                status: 503,
                reason: "backendError",
            },
        ));

        let err = backend
            .put("doomed", ReaderImpl::Body(Bytes::from_static(b"data")), 4)
            .await
            .expect_err("a persistent 5xx must fail the put");
        assert!(err.to_string().contains("drive"), "{err}");
        assert!(
            drive
                .files()
                .iter()
                .all(|file| file.mime_type == rustfs_gdrive_client::FOLDER_MIME_TYPE),
            "no data file may exist after a failed upload"
        );
        assert_eq!(
            backend.probe_transition_candidate("doomed").await.expect("probe"),
            TransitionCandidateProbe::Missing
        );
    }

    #[tokio::test]
    async fn rejected_credentials_surface_as_an_access_denied_response() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let backend = backend(&drive, "");
        drive.require_token("a-different-token");

        let err = backend.in_use().await.expect_err("the fake rejects the client token");
        let response = err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<ErrorResponse>())
            .expect("authentication failures carry an ErrorResponse");
        assert_eq!(response.status_code, http::StatusCode::FORBIDDEN);
        assert_eq!(response.code.as_str(), "AccessDenied");
    }

    #[tokio::test]
    async fn the_standard_tier_probe_passes_and_leaves_nothing_behind() {
        let drive = FakeDrive::start().await.expect("start fake drive");
        let boxed: WarmBackendImpl = Box::new(backend(&drive, "p"));

        check_warm_backend(Some(&boxed))
            .await
            .expect("put/get/remove probe against the fake drive");
        assert!(
            drive
                .files()
                .iter()
                .filter(|file| file.mime_type != rustfs_gdrive_client::FOLDER_MIME_TYPE)
                .all(|file| file.trashed),
            "the probe object must be trashed"
        );
        assert!(!boxed.in_use().await.expect("in_use after probe"));
    }
}
