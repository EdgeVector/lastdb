//! The row a relay stores for one item of a device stream.
//!
//! A relay stores the entry the node signed: the signed entry in its closed form, with nothing
//! added and nothing dropped, so the stored value is the value the node sent. The row names its
//! own version, so a relay can change what it keeps beside the entry without a second reader.
//!
//! The one declared exception: a row stored before rows named a version is a bare signed entry,
//! or `{"segment": {...}}`. [`StoredRow::read_stored`] reads both. A relay writes only rows of
//! [`STORED_ROW`].

use mutation_log::SignedEntry;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::SegmentAppend;

/// The version every stored row names.
pub const STORED_ROW: u32 = 1;

/// A stored log segment: the appended segment and its writer. The entries are in its blob.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredSegment {
    /// The writer of every entry in the segment.
    pub node_key: String,
    /// The device stream.
    pub device_id: String,
    /// The sequence number of the first entry.
    pub first_seq: u64,
    /// The sequence number of the last entry; the row is stored at it.
    pub last_seq: u64,
    /// The entry hash of the last entry.
    pub last_hash: String,
    /// SHA-256 of the blob.
    pub sha256: String,
    /// Length of the blob.
    pub bytes: u64,
}

impl StoredSegment {
    /// The stored form of `segment`, appended by `node_key`.
    #[must_use]
    pub fn new(node_key: &str, segment: &SegmentAppend) -> Self {
        Self {
            node_key: node_key.to_owned(),
            device_id: segment.device_id.clone(),
            first_seq: segment.first_seq,
            last_seq: segment.last_seq,
            last_hash: segment.last_hash.clone(),
            sha256: segment.sha256.clone(),
            bytes: segment.bytes,
        }
    }
}

/// One stored row: exactly one of `entry` and `segment`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredRow {
    /// [`STORED_ROW`].
    pub row: u32,
    /// The signed entry, as its writer signed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<Box<SignedEntry>>,
    /// A log segment in place of its entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<StoredSegment>,
}

/// What a stored row holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredItem {
    /// One signed entry.
    Entry(Box<SignedEntry>),
    /// A log segment.
    Segment(StoredSegment),
}

/// A segment row stored before rows named a version.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BareSegment {
    segment: StoredSegment,
}

impl From<StoredItem> for StoredRow {
    fn from(item: StoredItem) -> Self {
        let (entry, segment) = match item {
            StoredItem::Entry(entry) => (Some(entry), None),
            StoredItem::Segment(segment) => (None, Some(segment)),
        };
        Self {
            row: STORED_ROW,
            entry,
            segment,
        }
    }
}

impl StoredRow {
    /// The row of one signed entry.
    #[must_use]
    pub fn of_entry(entry: SignedEntry) -> Self {
        StoredItem::Entry(Box::new(entry)).into()
    }

    /// What the row holds.
    ///
    /// # Errors
    ///
    /// A message for a row of another version, or one that holds not exactly one item.
    pub fn item(self) -> Result<StoredItem, String> {
        if self.row != STORED_ROW {
            return Err(format!("a stored row of version {}", self.row));
        }
        match (self.entry, self.segment) {
            (Some(entry), None) => Ok(StoredItem::Entry(entry)),
            (None, Some(segment)) => Ok(StoredItem::Segment(segment)),
            _ => Err("a stored row holds one entry or one segment".to_owned()),
        }
    }

    /// Read a stored row from its JSON value. A value without `row` is a row stored before rows
    /// named a version: a bare signed entry, or `{"segment": {...}}`.
    ///
    /// # Errors
    ///
    /// A message when the value is no stored row. An entry that is not in its closed form is
    /// not one.
    pub fn read_stored(value: Value) -> Result<StoredItem, String> {
        let invalid = |error: serde_json::Error| format!("not a stored row: {error}");
        if value.get("row").is_some() {
            return serde_json::from_value::<Self>(value)
                .map_err(invalid)?
                .item();
        }
        if value.get("kind").is_none() && value.get("segment").is_some() {
            return serde_json::from_value::<BareSegment>(value)
                .map(|bare| StoredItem::Segment(bare.segment))
                .map_err(invalid);
        }
        serde_json::from_value::<SignedEntry>(value)
            .map(|entry| StoredItem::Entry(Box::new(entry)))
            .map_err(invalid)
    }
}
