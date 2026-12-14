//! The row a relay stores for one item of a device stream.
//!
//! A relay stores the frame the node signed: in a row, an entry is its frame in base64url
//! without padding, the exact bytes the node sent, with nothing added and nothing dropped. The
//! row names its own version, so a relay can change what it keeps beside the entry without a
//! second reader. A relay writes and reads only rows of [`STORED_ROW`].

use mutation_log::SignedEntry;
use serde::{Deserialize, Serialize};

use crate::SegmentAppend;

/// The version every stored row names.
pub const STORED_ROW: u32 = 2;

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
    /// The signed entry: the exact frame its writer signed.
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

    /// Read a stored row from its JSON bytes.
    ///
    /// # Errors
    ///
    /// A message when the bytes are no stored row of [`STORED_ROW`]. An entry whose frame does
    /// not verify is not one.
    pub fn read_stored(bytes: &[u8]) -> Result<StoredItem, String> {
        serde_json::from_slice::<Self>(bytes)
            .map_err(|error| format!("not a stored row: {error}"))?
            .item()
    }
}
