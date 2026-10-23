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

//! Drive resource model and request-side metadata validation.

use crate::error::DriveError;
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

/// MIME type Drive uses for folders.
pub const FOLDER_MIME_TYPE: &str = "application/vnd.google-apps.folder";
/// Drive limit: key plus value, in UTF-8 bytes, per custom property.
pub const MAX_PROPERTY_BYTES: usize = 124;
/// Drive limit: `appProperties` entries per file per application.
pub const MAX_APP_PROPERTIES: usize = 30;
/// Drive limit: public `properties` entries per file.
pub const MAX_PROPERTIES: usize = 30;

/// Response fields requested for every file resource.
pub(crate) const FILE_FIELDS: &str =
    "id,name,mimeType,size,md5Checksum,modifiedTime,createdTime,parents,trashed,properties,appProperties,description";

/// A Drive file or folder. Identity is `id`; `name` is not unique within a folder.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveFile {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub mime_type: String,
    /// Absent for folders; Drive encodes it as a decimal string.
    #[serde(default, deserialize_with = "de_size")]
    pub size: Option<u64>,
    #[serde(default)]
    pub md5_checksum: Option<String>,
    #[serde(default)]
    pub modified_time: Option<String>,
    #[serde(default)]
    pub created_time: Option<String>,
    #[serde(default)]
    pub parents: Vec<String>,
    #[serde(default)]
    pub trashed: bool,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub app_properties: BTreeMap<String, String>,
    #[serde(default)]
    pub description: Option<String>,
}

impl DriveFile {
    pub fn is_folder(&self) -> bool {
        self.mime_type == FOLDER_MIME_TYPE
    }
}

fn de_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Size {
        Text(String),
        Number(u64),
    }
    match Option::<Size>::deserialize(deserializer)? {
        None => Ok(None),
        Some(Size::Number(n)) => Ok(Some(n)),
        Some(Size::Text(text)) => text.parse().map(Some).map_err(serde::de::Error::custom),
    }
}

/// One page of a folder listing.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FilePage {
    #[serde(default)]
    pub files: Vec<DriveFile>,
    /// Pass back to fetch the next page; `None` on the last page.
    #[serde(default)]
    pub next_page_token: Option<String>,
}

/// Metadata written together with the file content.
#[derive(Debug, Clone, Default)]
pub struct FileMetadata {
    /// Private to the writing application (`rfs_*` keys).
    pub app_properties: BTreeMap<String, String>,
    /// Visible to every principal; restore must not depend on which account wrote them.
    pub properties: BTreeMap<String, String>,
    pub description: Option<String>,
    /// Defaults to `application/octet-stream`.
    pub mime_type: Option<String>,
    /// RFC 3339; preserves the source object's mtime.
    pub modified_time: Option<String>,
}

impl FileMetadata {
    pub(crate) fn validate(&self) -> Result<(), DriveError> {
        validate_properties("appProperties", self.app_properties.iter(), MAX_APP_PROPERTIES)?;
        validate_properties("properties", self.properties.iter(), MAX_PROPERTIES)
    }
}

/// Partial update of a file's custom properties; `None` values remove the key.
#[derive(Debug, Clone, Default)]
pub struct PropertyUpdate {
    pub app_properties: BTreeMap<String, Option<String>>,
    pub properties: BTreeMap<String, Option<String>>,
}

impl PropertyUpdate {
    pub(crate) fn validate(&self) -> Result<(), DriveError> {
        fn present(map: &BTreeMap<String, Option<String>>) -> impl Iterator<Item = (&String, &String)> {
            map.iter().filter_map(|(k, v)| v.as_ref().map(|v| (k, v)))
        }
        // The per-file count cap applies to the stored total, which an update cannot know;
        // only the per-entry size is checked here and Drive enforces the count.
        validate_properties("appProperties", present(&self.app_properties), usize::MAX)?;
        validate_properties("properties", present(&self.properties), usize::MAX)
    }
}

fn validate_properties<'a>(
    kind: &str,
    entries: impl Iterator<Item = (&'a String, &'a String)>,
    max_entries: usize,
) -> Result<(), DriveError> {
    let mut count = 0usize;
    for (key, value) in entries {
        count += 1;
        if key.is_empty() {
            return Err(DriveError::InvalidRequest(format!("{kind} key must not be empty")));
        }
        if key.len().saturating_add(value.len()) > MAX_PROPERTY_BYTES {
            return Err(DriveError::InvalidRequest(format!(
                "{kind} entry exceeds {MAX_PROPERTY_BYTES} bytes (key and value combined)"
            )));
        }
    }
    if count > max_entries {
        return Err(DriveError::InvalidRequest(format!("{kind} exceeds {max_entries} entries")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_decodes_string_size_and_defaults() {
        let file: DriveFile = serde_json::from_str(r#"{"id":"f1","name":"n","size":"1234","appProperties":{"a":"b"}}"#)
            .expect("decode file resource");
        assert_eq!(file.size, Some(1234));
        assert_eq!(file.app_properties.get("a").map(String::as_str), Some("b"));
        assert!(!file.trashed);
        assert!(file.parents.is_empty());
    }

    #[test]
    fn folder_has_no_size() {
        let file: DriveFile =
            serde_json::from_str(&format!(r#"{{"id":"d","mimeType":"{FOLDER_MIME_TYPE}"}}"#)).expect("decode folder resource");
        assert!(file.is_folder());
        assert_eq!(file.size, None);
    }

    #[test]
    fn property_limits_are_enforced_in_bytes() {
        let mut meta = FileMetadata::default();
        meta.app_properties.insert("k".into(), "v".repeat(123));
        meta.validate().expect("124 bytes combined is allowed");
        meta.app_properties.insert("k".into(), "v".repeat(124));
        assert!(meta.validate().is_err(), "125 bytes combined must be rejected");

        let mut multibyte = FileMetadata::default();
        multibyte.properties.insert("k".into(), "é".repeat(62));
        assert!(multibyte.validate().is_err(), "limit counts UTF-8 bytes, not chars");
    }

    #[test]
    fn property_count_limit_is_enforced() {
        let mut meta = FileMetadata::default();
        for i in 0..=MAX_APP_PROPERTIES {
            meta.app_properties.insert(format!("k{i}"), "v".into());
        }
        assert!(meta.validate().is_err());
    }

    #[test]
    fn update_with_removals_skips_removed_entries() {
        let mut update = PropertyUpdate::default();
        update.app_properties.insert("gone".into(), None);
        update.validate().expect("removal needs no value");
    }
}
