//! Log segments (`docs/designs/relay-protocol.md`, "Log segments").
//!
//! A segment is a run of consecutive signed entries of one device stream whose bytes live in one
//! blob. The relay stores one item for it, in the stream directory at `{last_seq}.json`, the same
//! place an entry at `last_seq` would have. The item holds the segment and nothing of
//! the entries. A read returns the item in its place in the stream, with the presigned URL of the
//! blob, and the reader checks the entries it fetches.

use std::path::PathBuf;

use mutation_log::SignedEntry;
use relay_protocol::{error_fields, SegmentAppend, StoredItem, StoredRow};
use serde::{Deserialize, Serialize};

use crate::error::{ApiError, ApiResult};
use crate::store::{atomic_write, EntryKey, Store};

pub(crate) use relay_protocol::StoredSegment;

/// One stored item of a stream: a signed entry, or a segment. On disk it is a
/// `relay_protocol::StoredRow`; a file stored before rows named a version is still read.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(into = "StoredRow", try_from = "serde_json::Value")]
pub(crate) enum StoredLogItem {
    /// A log segment.
    Segment {
        /// The stored segment fields.
        segment: StoredSegment,
    },
    /// One signed entry (boxed: the enum would otherwise trip `large_enum_variant`).
    Entry(Box<SignedEntry>),
}

impl From<StoredLogItem> for StoredRow {
    fn from(item: StoredLogItem) -> Self {
        match item {
            StoredLogItem::Segment { segment } => StoredItem::Segment(segment),
            StoredLogItem::Entry(entry) => StoredItem::Entry(entry),
        }
        .into()
    }
}

impl TryFrom<serde_json::Value> for StoredLogItem {
    type Error = String;

    fn try_from(value: serde_json::Value) -> Result<Self, String> {
        Ok(match StoredRow::read_stored(value)? {
            StoredItem::Segment(segment) => Self::Segment { segment },
            StoredItem::Entry(entry) => Self::Entry(entry),
        })
    }
}

/// The bytes of the row a relay stores for `entry`.
pub(crate) fn entry_row(entry: &SignedEntry) -> Option<Vec<u8>> {
    serde_json::to_vec(&StoredRow::of_entry(entry.clone())).ok()
}

/// The entry a stored file holds, or `None` for a segment or a file that is no stored row.
pub(crate) fn stored_entry(bytes: &[u8]) -> Option<SignedEntry> {
    match serde_json::from_slice::<StoredLogItem>(bytes).ok()? {
        StoredLogItem::Entry(entry) => Some(*entry),
        StoredLogItem::Segment { .. } => None,
    }
}

/// The span and hash of a stored segment item, or `None` for an entry.
pub(crate) struct Span {
    pub(crate) first_seq: u64,
    pub(crate) last_seq: u64,
    pub(crate) last_hash: String,
}

/// The span of a stored item when it is a segment.
pub(crate) fn span(item: &StoredLogItem) -> Option<Span> {
    match item {
        StoredLogItem::Segment { segment } => Some(Span {
            first_seq: segment.first_seq,
            last_seq: segment.last_seq,
            last_hash: segment.last_hash.clone(),
        }),
        StoredLogItem::Entry(_) => None,
    }
}

/// The first and last sequence number a stored item covers: its own for an entry.
pub(crate) fn covers(key: u64, item: &StoredLogItem) -> (u64, u64) {
    match span(item) {
        Some(span) => (span.first_seq, span.last_seq),
        None => (key, key),
    }
}

/// The hash of the last entry a stored item covers.
pub(crate) fn last_hash(item: &StoredLogItem) -> ApiResult<String> {
    match item {
        StoredLogItem::Segment { segment } => Ok(segment.last_hash.clone()),
        StoredLogItem::Entry(entry) => crate::heads::hash_of(entry),
    }
}

/// What an append of a segment did.
pub(crate) enum Appended {
    Stored,
    Duplicate,
}

impl Store {
    /// Store a segment of `node_key` (the caller, already checked to be the publisher). The
    /// caller holds the locks that a `blob.drop` takes, so the blob cannot go between the check
    /// and the write.
    pub(crate) async fn append_segment(
        &self,
        database_id: &str,
        node_key: &str,
        segment: &SegmentAppend,
    ) -> ApiResult<Appended> {
        let device = segment.device_id.as_str();
        let head = self
            .heads
            .head_seq(database_id, node_key, device)
            .unwrap_or(0);
        let floor = self.heads.floor(database_id, node_key, device);
        if head >= segment.last_seq || floor >= segment.last_seq {
            return Ok(Appended::Duplicate);
        }
        let path = self.item_path(database_id, node_key, device, segment.last_seq);
        // An entry stored beyond the gap that the segment would fill: the items would overlap.
        let dir = path.parent().unwrap_or(&path);
        let overlaps = crate::store_read::stored_keys(dir, segment.first_seq)
            .await?
            .first()
            .is_some_and(|key| *key <= segment.last_seq);
        if head + 1 != segment.first_seq || floor >= segment.first_seq || overlaps {
            return Err(ApiError::conflict(error_fields::SEGMENT_FIRST_SEQ));
        }
        let (bytes, _) = self
            .blob_meta(database_id, &segment.sha256)
            .await
            .map_err(|_| ApiError::not_found(error_fields::SEGMENT_SHA256))?;
        if bytes != segment.bytes {
            return Err(ApiError::not_found(error_fields::SEGMENT_SHA256));
        }
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        }
        let item = StoredLogItem::Segment {
            segment: StoredSegment::new(node_key, segment),
        };
        let item =
            serde_json::to_vec(&item).map_err(|_| ApiError::invalid(error_fields::SEGMENT))?;
        atomic_write(&path, &item).await?;
        let span = Span {
            first_seq: segment.first_seq,
            last_seq: segment.last_seq,
            last_hash: segment.last_hash.clone(),
        };
        self.heads
            .record_segment(database_id, node_key, device, span);
        Ok(Appended::Stored)
    }

    /// The file of the item stored at `seq`.
    pub(crate) fn item_path(
        &self,
        database_id: &str,
        node_key: &str,
        device: &str,
        seq: u64,
    ) -> PathBuf {
        self.entry_path(&EntryKey {
            database_id: database_id.to_owned(),
            node_key: node_key.to_owned(),
            device_id: device.to_owned(),
            writer_seq: seq,
        })
    }
}
