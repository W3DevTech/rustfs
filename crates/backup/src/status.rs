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

//! Backup status record kept in each object version's metadata.
//!
//! The record is the durable journal: a version is backed up iff its metadata carries a record
//! whose ETag equals the version's current ETag. A record written for an overwritten object is
//! therefore self-invalidating, so no lock is needed between the upload and the stamp.

use crate::error::BackupError;
use crate::storage::ObjectVersion;
use rustfs_utils::http::{SUFFIX_BACKUP_GDRIVE, contains_key_str, get_consistent_str, insert_str};
use std::collections::HashMap;

const RECORD_VERSION: &str = "v1";
/// Location marker for a version whose data now lives only in an ILM tier. It is outside the Drive
/// file-id alphabet, so it can never be mistaken for a file id.
const TIER_MARKER: &str = "~tier";
const MAX_FILE_ID_LEN: usize = 128;
const MAX_ETAG_LEN: usize = 256;

/// Where the backed-up copy of a version lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    /// Drive file holding the object content.
    Drive(String),
    /// The content was transitioned to an ILM tier; backup keeps only this link.
    Tier,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupStatus {
    pub location: Location,
    pub etag: String,
    pub unix_ts: u64,
}

/// What a version's metadata says about its backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatusRead {
    Missing,
    Valid(BackupStatus),
    /// A record exists but cannot be trusted (bad syntax or conflicting aliases); treated as missing.
    Corrupt,
}

impl BackupStatus {
    /// `v1;<fileId|~tier>;<etag>;<unix_ts>`.
    pub fn encode(&self) -> Result<String, BackupError> {
        validate_etag(&self.etag)?;
        let location = match &self.location {
            Location::Drive(id) => {
                validate_file_id(id)?;
                id.as_str()
            }
            Location::Tier => TIER_MARKER,
        };
        Ok(format!("{RECORD_VERSION};{location};{};{}", self.etag, self.unix_ts))
    }

    pub fn parse(value: &str) -> Result<Self, BackupError> {
        let mut parts = value.split(';');
        let (Some(version), Some(location), Some(etag), Some(ts), None) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(BackupError::Status("expected four fields".to_string()));
        };
        if version != RECORD_VERSION {
            return Err(BackupError::Status(format!("unsupported record version {version:?}")));
        }
        validate_etag(etag)?;
        let location = if location == TIER_MARKER {
            Location::Tier
        } else {
            validate_file_id(location)?;
            Location::Drive(location.to_string())
        };
        let unix_ts = ts
            .parse::<u64>()
            .map_err(|_| BackupError::Status("timestamp is not an unsigned integer".to_string()))?;
        Ok(Self {
            location,
            etag: etag.to_string(),
            unix_ts,
        })
    }
}

fn validate_file_id(id: &str) -> Result<(), BackupError> {
    if id.is_empty() || id.len() > MAX_FILE_ID_LEN || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        return Err(BackupError::Status("file id must match [A-Za-z0-9_-]{1,128}".to_string()));
    }
    Ok(())
}

fn validate_etag(etag: &str) -> Result<(), BackupError> {
    if etag.is_empty() || etag.len() > MAX_ETAG_LEN || etag.chars().any(|c| c == ';' || c.is_control() || c.is_whitespace()) {
        return Err(BackupError::Status("etag is empty or contains reserved characters".to_string()));
    }
    Ok(())
}

/// Read the status record from object metadata (either internal prefix).
pub fn read_from_metadata(metadata: &HashMap<String, String>) -> StatusRead {
    if !contains_key_str(metadata, SUFFIX_BACKUP_GDRIVE) {
        return StatusRead::Missing;
    }
    // Conflicting or empty aliases fail closed: the record is ignored and rewritten by the next upload.
    match get_consistent_str(metadata, SUFFIX_BACKUP_GDRIVE).map(BackupStatus::parse) {
        Some(Ok(status)) => StatusRead::Valid(status),
        _ => StatusRead::Corrupt,
    }
}

/// Metadata to merge into a version so it carries `status_value` under both internal prefixes.
pub fn stamp_metadata(status_value: &str) -> HashMap<String, String> {
    let mut metadata = HashMap::with_capacity(2);
    insert_str(&mut metadata, SUFFIX_BACKUP_GDRIVE, status_value.to_string());
    metadata
}

/// What the backup does with a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    SkipDeleteMarker,
    SkipSsec,
    UpToDate,
    /// Transitioned: record a tier link and drop any earlier Drive copy ("one copy").
    LinkTier,
    Upload,
}

pub fn classify(version: &ObjectVersion) -> Action {
    if version.delete_marker {
        return Action::SkipDeleteMarker;
    }
    if version.ssec {
        return Action::SkipSsec;
    }
    let recorded = match &version.status {
        StatusRead::Valid(status) if status.etag == version.etag => Some(&status.location),
        _ => None,
    };
    match (version.transitioned, recorded) {
        (true, Some(Location::Tier)) | (false, Some(Location::Drive(_))) => Action::UpToDate,
        (true, _) => Action::LinkTier,
        (false, _) => Action::Upload,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_utils::http::{MINIO_INTERNAL_PREFIX, RUSTFS_INTERNAL_PREFIX};

    fn version(status: StatusRead) -> ObjectVersion {
        ObjectVersion {
            bucket: "b".into(),
            key: "k".into(),
            version_id: None,
            etag: "e1".into(),
            size: Some(1),
            mod_time_unix: None,
            content_type: None,
            user_metadata: Default::default(),
            tags: String::new(),
            delete_marker: false,
            transitioned: false,
            tier_remote_version: None,
            ssec: false,
            status,
        }
    }

    fn drive(etag: &str) -> StatusRead {
        StatusRead::Valid(BackupStatus {
            location: Location::Drive("file_1-A".into()),
            etag: etag.into(),
            unix_ts: 7,
        })
    }

    #[test]
    fn record_round_trips_for_drive_and_tier() {
        for location in [Location::Drive("1AbC_-xyz".into()), Location::Tier] {
            let status = BackupStatus {
                location,
                etag: "d41d8cd98f00b204e9800998ecf8427e-3".into(),
                unix_ts: 1_700_000_000,
            };
            let encoded = status.encode().expect("encode status");
            assert_eq!(BackupStatus::parse(&encoded).expect("parse status"), status);
        }
    }

    #[test]
    fn parse_rejects_malformed_records() {
        for bad in [
            "",
            "v1;f;e",
            "v1;f;e;1;extra",
            "v2;f;e;1",
            "v1;;e;1",
            "v1;f;;1",
            "v1;f;e;-1",
            "v1;f;e;x",
            "v1;bad id;e;1",
            "v1;f/g;e;1",
        ] {
            assert!(BackupStatus::parse(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn encode_rejects_etags_that_break_the_format() {
        for etag in ["", "a;b", "a b", "a\nb"] {
            let status = BackupStatus {
                location: Location::Tier,
                etag: etag.into(),
                unix_ts: 1,
            };
            assert!(status.encode().is_err(), "{etag:?} must be rejected");
        }
    }

    #[test]
    fn metadata_carries_both_prefixes_and_reads_back_from_either() {
        let status = BackupStatus {
            location: Location::Drive("f1".into()),
            etag: "e".into(),
            unix_ts: 9,
        };
        let value = status.encode().expect("encode status");
        let metadata = stamp_metadata(&value);
        assert_eq!(metadata.get(&format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_BACKUP_GDRIVE}")), Some(&value));
        assert_eq!(metadata.get(&format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_BACKUP_GDRIVE}")), Some(&value));
        assert_eq!(read_from_metadata(&metadata), StatusRead::Valid(status.clone()));

        let minio_only: HashMap<String, String> = metadata
            .into_iter()
            .filter(|(key, _)| key.starts_with(MINIO_INTERNAL_PREFIX))
            .collect();
        assert_eq!(read_from_metadata(&minio_only), StatusRead::Valid(status));
    }

    #[test]
    fn missing_conflicting_and_garbled_records_are_distinguished() {
        assert_eq!(read_from_metadata(&HashMap::new()), StatusRead::Missing);

        let mut conflicting = HashMap::new();
        conflicting.insert(format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_BACKUP_GDRIVE}"), "v1;f1;e;1".to_string());
        conflicting.insert(format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_BACKUP_GDRIVE}"), "v1;f2;e;1".to_string());
        assert_eq!(read_from_metadata(&conflicting), StatusRead::Corrupt);

        let mut garbled = HashMap::new();
        insert_str(&mut garbled, SUFFIX_BACKUP_GDRIVE, "nonsense".to_string());
        assert_eq!(read_from_metadata(&garbled), StatusRead::Corrupt);
    }

    #[test]
    fn classify_follows_the_record_and_the_etag() {
        assert_eq!(classify(&version(StatusRead::Missing)), Action::Upload);
        assert_eq!(classify(&version(StatusRead::Corrupt)), Action::Upload);
        assert_eq!(classify(&version(drive("e1"))), Action::UpToDate);
        assert_eq!(classify(&version(drive("old"))), Action::Upload, "an overwritten object is stale");
    }

    #[test]
    fn classify_skips_delete_markers_and_ssec_before_anything_else() {
        let mut marker = version(drive("e1"));
        marker.delete_marker = true;
        assert_eq!(classify(&marker), Action::SkipDeleteMarker);

        let mut ssec = version(StatusRead::Missing);
        ssec.ssec = true;
        assert_eq!(classify(&ssec), Action::SkipSsec);
    }

    #[test]
    fn transitioned_versions_need_a_tier_link_not_an_upload() {
        let mut tiered = version(StatusRead::Missing);
        tiered.transitioned = true;
        assert_eq!(classify(&tiered), Action::LinkTier);

        tiered.status = drive("e1");
        assert_eq!(classify(&tiered), Action::LinkTier, "an earlier Drive copy must be dropped");

        tiered.status = StatusRead::Valid(BackupStatus {
            location: Location::Tier,
            etag: "e1".into(),
            unix_ts: 1,
        });
        assert_eq!(classify(&tiered), Action::UpToDate);
    }
}
