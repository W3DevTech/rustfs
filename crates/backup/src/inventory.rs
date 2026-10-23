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

//! Per-object storage location for the admin console: where the bytes of a version live and whether a
//! current backup copy exists, derived from the version's own metadata (the backup status record).

use crate::status::{Location, StatusRead};
use crate::storage::ObjectVersion;
use serde::Serialize;

/// Hard cap on one inventory page.
pub const MAX_INVENTORY_KEYS: u16 = 1000;
/// Page size when the caller does not ask for one.
pub const DEFAULT_INVENTORY_KEYS: u16 = 100;

/// Where the bytes of a version live.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectLocation {
    /// Only on this deployment's disks.
    Local,
    /// On disk and backed up to Drive with the current content.
    LocalAndDrive,
    /// Transitioned: the bytes live only in the ILM tier.
    Drive,
}

/// What the backup knows about a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupState {
    /// No usable backup record.
    None,
    /// A record exists but not for the current content.
    Pending,
    /// A record matches the current content.
    Current,
    /// The version lives in an ILM tier.
    Tier,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classification {
    pub location: ObjectLocation,
    pub backup_state: BackupState,
    pub backed_up_at: Option<u64>,
    pub drive_file_id: Option<String>,
    pub tier: Option<String>,
}

/// Classify one non-delete-marker version. `tier` is the ILM tier the version was transitioned to, if any.
pub fn classify(version: &ObjectVersion, tier: Option<&str>) -> Classification {
    let matching = match &version.status {
        StatusRead::Valid(status) if status.etag == version.etag => Some(status),
        _ => None,
    };
    let backed_up_at = matching.map(|status| status.unix_ts);
    if version.transitioned {
        return Classification {
            location: ObjectLocation::Drive,
            backup_state: BackupState::Tier,
            backed_up_at,
            drive_file_id: version.tier_remote_version.clone(),
            tier: tier.filter(|name| !name.is_empty()).map(str::to_string),
        };
    }
    match matching {
        Some(status) => match &status.location {
            Location::Drive(file_id) => Classification {
                location: ObjectLocation::LocalAndDrive,
                backup_state: BackupState::Current,
                backed_up_at,
                drive_file_id: Some(file_id.clone()),
                tier: None,
            },
            // A tier link on a version that is not transitioned (for example after a restore from the tier):
            // there is no Drive copy of the current bytes, and the next pass uploads one.
            Location::Tier => local(BackupState::Pending),
        },
        None => match &version.status {
            StatusRead::Valid(_) => local(BackupState::Pending),
            StatusRead::Missing | StatusRead::Corrupt => local(BackupState::None),
        },
    }
}

fn local(backup_state: BackupState) -> Classification {
    Classification {
        location: ObjectLocation::Local,
        backup_state,
        backed_up_at: None,
        drive_file_id: None,
        tier: None,
    }
}

/// One listed object (the latest version of a key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InventoryEntry {
    pub key: String,
    pub version_id: Option<String>,
    pub size: Option<u64>,
    pub etag: String,
    /// RFC 3339, UTC, whole seconds.
    pub last_modified: Option<String>,
    pub classification: Classification,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InventoryPage {
    pub entries: Vec<InventoryEntry>,
    /// Pass back as the marker to continue; `None` when the listing is complete.
    pub next_marker: Option<String>,
    pub truncated: bool,
}

/// One object of the page document (`GET /v3/backup/objects`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ObjectDoc {
    pub key: String,
    pub version_id: Option<String>,
    pub size: Option<u64>,
    pub etag: String,
    pub last_modified: Option<String>,
    pub location: ObjectLocation,
    pub backup_state: BackupState,
    pub backed_up_at: Option<u64>,
    pub drive_file_id: Option<String>,
    pub tier: Option<String>,
}

/// Per-page tally of locations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct LocationCounts {
    pub local: u64,
    pub local_and_drive: u64,
    pub drive: u64,
}

/// The page document: the objects of one page, their location tally, and the continuation marker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PageDoc {
    pub bucket: String,
    pub prefix: String,
    pub objects: Vec<ObjectDoc>,
    pub counts: LocationCounts,
    pub next_marker: Option<String>,
    pub truncated: bool,
}

impl InventoryPage {
    /// The response document for this page of `bucket` listed under `prefix`.
    pub fn document(&self, bucket: &str, prefix: &str) -> PageDoc {
        let mut counts = LocationCounts::default();
        let objects = self
            .entries
            .iter()
            .map(|entry| {
                let class = &entry.classification;
                match class.location {
                    ObjectLocation::Local => counts.local += 1,
                    ObjectLocation::LocalAndDrive => counts.local_and_drive += 1,
                    ObjectLocation::Drive => counts.drive += 1,
                }
                ObjectDoc {
                    key: entry.key.clone(),
                    version_id: entry.version_id.clone(),
                    size: entry.size,
                    etag: entry.etag.clone(),
                    last_modified: entry.last_modified.clone(),
                    location: class.location,
                    backup_state: class.backup_state,
                    backed_up_at: class.backed_up_at,
                    drive_file_id: class.drive_file_id.clone(),
                    tier: class.tier.clone(),
                }
            })
            .collect();
        PageDoc {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            objects,
            counts,
            next_marker: self.next_marker.clone(),
            truncated: self.truncated,
        }
    }
}

/// Why a page could not be listed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InventoryError {
    #[error("the bucket does not exist")]
    NoSuchBucket,
    #[error("the object listing failed")]
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::BackupStatus;

    fn version(status: StatusRead) -> ObjectVersion {
        ObjectVersion {
            bucket: "photos".into(),
            key: "a.jpg".into(),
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

    fn record(location: Location, etag: &str) -> StatusRead {
        StatusRead::Valid(BackupStatus {
            location,
            etag: etag.into(),
            unix_ts: 1_792_750_345,
        })
    }

    #[test]
    fn no_record_means_local_and_none() {
        for status in [StatusRead::Missing, StatusRead::Corrupt] {
            let c = classify(&version(status), None);
            assert_eq!((c.location, c.backup_state), (ObjectLocation::Local, BackupState::None));
            assert_eq!((c.backed_up_at, c.drive_file_id, c.tier), (None, None, None));
        }
    }

    #[test]
    fn a_record_for_the_current_etag_is_local_and_drive() {
        let c = classify(&version(record(Location::Drive("1AbC".into()), "e1")), None);
        assert_eq!((c.location, c.backup_state), (ObjectLocation::LocalAndDrive, BackupState::Current));
        assert_eq!(
            (c.backed_up_at, c.drive_file_id.as_deref(), c.tier),
            (Some(1_792_750_345), Some("1AbC"), None)
        );
    }

    #[test]
    fn a_record_for_an_older_etag_is_pending() {
        let c = classify(&version(record(Location::Drive("1AbC".into()), "old")), None);
        assert_eq!((c.location, c.backup_state), (ObjectLocation::Local, BackupState::Pending));
        assert_eq!((c.backed_up_at, c.drive_file_id), (None, None));
    }

    #[test]
    fn a_transitioned_version_is_drive_with_its_tier_and_remote_file() {
        let mut v = version(StatusRead::Missing);
        v.transitioned = true;
        v.tier_remote_version = Some("1TierFile".into());
        let c = classify(&v, Some("COLD-DRIVE"));
        assert_eq!((c.location, c.backup_state), (ObjectLocation::Drive, BackupState::Tier));
        assert_eq!(
            (c.drive_file_id.as_deref(), c.tier.as_deref(), c.backed_up_at),
            (Some("1TierFile"), Some("COLD-DRIVE"), None)
        );

        // A tier link record for the current content supplies the timestamp; an unknown tier or remote id stay null.
        let mut v = version(record(Location::Tier, "e1"));
        v.transitioned = true;
        let c = classify(&v, Some(""));
        assert_eq!(
            (c.location, c.backed_up_at, c.drive_file_id, c.tier),
            (ObjectLocation::Drive, Some(1_792_750_345), None, None)
        );
    }

    #[test]
    fn a_tier_link_on_a_version_that_is_not_transitioned_is_pending() {
        let c = classify(&version(record(Location::Tier, "e1")), None);
        assert_eq!(
            (c.location, c.backup_state, c.backed_up_at),
            (ObjectLocation::Local, BackupState::Pending, None)
        );
    }

    #[test]
    fn labels_serialize_as_the_contract_spells_them() {
        let json = serde_json::to_string(&[ObjectLocation::Local, ObjectLocation::LocalAndDrive, ObjectLocation::Drive])
            .expect("locations serialize");
        assert_eq!(json, r#"["local","local_and_drive","drive"]"#);
        let json = serde_json::to_string(&[
            BackupState::None,
            BackupState::Pending,
            BackupState::Current,
            BackupState::Tier,
        ])
        .expect("states serialize");
        assert_eq!(json, r#"["none","pending","current","tier"]"#);
    }

    #[test]
    fn the_page_document_tallies_locations_and_keeps_the_contract_field_names() {
        let entry = |key: &str, location, backup_state| InventoryEntry {
            key: key.into(),
            version_id: None,
            size: Some(5),
            etag: "e1".into(),
            last_modified: Some("2026-10-23T09:10:11Z".into()),
            classification: Classification {
                location,
                backup_state,
                backed_up_at: None,
                drive_file_id: None,
                tier: None,
            },
        };
        let page = InventoryPage {
            entries: vec![
                entry("a", ObjectLocation::Local, BackupState::None),
                entry("b", ObjectLocation::Local, BackupState::Pending),
                entry("c", ObjectLocation::LocalAndDrive, BackupState::Current),
                entry("d", ObjectLocation::Drive, BackupState::Tier),
            ],
            next_marker: Some("d".into()),
            truncated: true,
        };
        let json = serde_json::to_value(page.document("photos", "2024/")).expect("page serializes");
        assert_eq!(json["bucket"], "photos");
        assert_eq!(json["prefix"], "2024/");
        assert_eq!(json["counts"], serde_json::json!({ "local": 2, "local_and_drive": 1, "drive": 1 }));
        assert_eq!(json["next_marker"], "d");
        assert_eq!(json["truncated"], true);
        let first = json["objects"][0].as_object().expect("object entry");
        let mut names: Vec<&str> = first.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "backed_up_at",
                "backup_state",
                "drive_file_id",
                "etag",
                "key",
                "last_modified",
                "location",
                "size",
                "tier",
                "version_id"
            ]
        );
        assert_eq!(json["objects"][3]["backup_state"], "tier");

        let empty = serde_json::to_value(InventoryPage::default().document("b", "")).expect("empty page serializes");
        assert_eq!(empty["next_marker"], serde_json::Value::Null);
        assert_eq!(empty["truncated"], false);
    }
}
