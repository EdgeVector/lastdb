//! Canonical on-disk KV row JSON schemas for `records`, `metadata`,
//! `schema_states`, `accepted_entries`, and `accepted_state` collections.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::versions::{MAX_INLINE_FILE_BYTES, MAX_INLINE_LABEL_BYTES, RECORD_FILE_CHUNK_BYTES};

pub use crate::dto_store_spool::{
    accepted_kind, accepted_member, AcceptedBodyRow, AcceptedFileSectionRow,
    AcceptedInlineSectionRow, AuthorClockRow, ChangeFeedRow, CloudScopeRow, LocalAuthorRow,
    ReplayStreamHeadRow, RetentionSourceRow, SchemaRetentionPolicyRow, SpoolEntryMetaRow,
    SpoolStateRow, SpoolUploadCheckpointRow, StreamProgressRow,
};

/// Validation error for [`StreamId`], [`PositionRow`], and [`StreamProgressRow`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PortableMutationError {
    Invalid(&'static str),
}

impl fmt::Display for PortableMutationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for PortableMutationError {}

/// Canonical non-nil lowercase UUID identifying a local author stream.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct StreamId(String);

impl StreamId {
    /// Return the canonical UUID string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for StreamId {
    type Err = PortableMutationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value.to_owned())
    }
}

impl TryFrom<String> for StreamId {
    type Error = PortableMutationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if crate::layout::is_canonical_lowercase_uuid(&value)
            && value != "00000000-0000-0000-0000-000000000000"
        {
            Ok(Self(value))
        } else {
            Err(PortableMutationError::Invalid(
                "stream ID must be a canonical nonnil UUID",
            ))
        }
    }
}

/// Primary or alternate record key (`hash` / `range`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct KeyValueRow {
    pub hash: Option<String>,
    pub range: Option<String>,
}

impl KeyValueRow {
    /// Construct a record key from optional hash and range components.
    #[must_use]
    pub fn new(hash: Option<String>, range: Option<String>) -> Self {
        Self { hash, range }
    }

    /// Encode this key into its canonical JSON storage key string.
    #[must_use]
    pub fn to_storage_key(&self) -> String {
        serde_json::to_string(self).expect("KeyValueRow is always JSON-serializable")
    }

    /// Compare two keys in page order using a custom range comparator.
    #[must_use]
    pub fn cmp_page_order_with(
        &self,
        other: &Self,
        cmp_ranges: impl FnOnce(&str, &str) -> std::cmp::Ordering,
    ) -> std::cmp::Ordering {
        cmp_ranges(
            self.range.as_deref().unwrap_or(""),
            other.range.as_deref().unwrap_or(""),
        )
        .then_with(|| {
            self.hash
                .as_deref()
                .unwrap_or("")
                .cmp(other.hash.as_deref().unwrap_or(""))
        })
    }
}

impl fmt::Display for KeyValueRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.hash, &self.range) {
            (Some(h), Some(r)) => write!(f, "{h}:{r}"),
            (Some(s), None) | (None, Some(s)) => f.write_str(s),
            (None, None) => Ok(()),
        }
    }
}

/// Logical stream position (`source_stream`, `seq`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct PositionRow {
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub source_stream: StreamId,
    pub seq: u64,
}

impl PositionRow {
    /// Validate that the mutation sequence number starts at one.
    pub fn validate(&self) -> Result<(), PortableMutationError> {
        if self.seq == 0 {
            return Err(PortableMutationError::Invalid(
                "mutation sequence starts at one",
            ));
        }
        Ok(())
    }
}

/// Last-writer-wins record stamp (`time_ms`, `position`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StampRow {
    pub time_ms: u64,
    pub position: PositionRow,
}

/// Reserved metadata key written by the node for record creation authorship.
pub const CREATED_BY_META_KEY: &str = "created_by";
/// Reserved metadata key written by the node for record update authorship.
pub const UPDATED_BY_META_KEY: &str = "updated_by";

/// Optional metadata stored inside [`StoredRecordRow`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordMetadataRow {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub source_file_name: Option<String>,
    pub metadata: BTreeMap<String, String>,
}

impl RecordMetadataRow {
    /// True when `key` is reserved for node-owned author tracking.
    #[must_use]
    pub fn is_reserved_author_key(key: &str) -> bool {
        key == CREATED_BY_META_KEY || key == UPDATED_BY_META_KEY
    }

    /// Drop `created_by` and `updated_by` keys, returning `None` if nothing remains.
    #[must_use]
    pub fn drop_reserved_authors(mut self) -> Option<Self> {
        self.metadata
            .retain(|key, _| !Self::is_reserved_author_key(key));
        (self.source_file_name.is_some() || !self.metadata.is_empty()).then_some(self)
    }
}

/// File attachment marker inside [`StoredRecordRow`] and [`InlineFileRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FileMarkerRow {
    /// The owner confirmed this file version unavailable. Preserve its identity.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub missing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    pub size_bytes: u64,
    pub sha256: String,
}

/// One plaintext window of a chunked record file ([`FileChunksRow`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FileChunkRow {
    pub size_bytes: u64,
    pub sha256: String,
}

/// Ordered chunk map for a record file larger than one run value.
///
/// Present only when the file is stored as `fb:…:cNNNN` CAS rows. The record's
/// [`FileMarkerRow`] still names the whole plaintext size and SHA-256.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FileChunksRow {
    pub v: u8,
    pub chunk_bytes: u64,
    pub chunks: Vec<FileChunkRow>,
}

impl FileChunksRow {
    /// Current chunk-map version written by this build.
    pub const VERSION: u8 = 1;

    /// True when the map matches `total_size` and the fixed chunk window.
    #[must_use]
    pub fn is_well_formed(&self, total_size: u64) -> bool {
        if self.v != Self::VERSION
            || self.chunk_bytes != RECORD_FILE_CHUNK_BYTES
            || self.chunks.len() < 2
        {
            return false;
        }
        let mut summed = 0u64;
        let last = self.chunks.len() - 1;
        for (i, chunk) in self.chunks.iter().enumerate() {
            let ok_size = if i == last {
                (1..=self.chunk_bytes).contains(&chunk.size_bytes)
            } else {
                chunk.size_bytes == self.chunk_bytes
            };
            if !ok_size
                || chunk.sha256.len() != 64
                || !chunk
                    .sha256
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            {
                return false;
            }
            summed = match summed.checked_add(chunk.size_bytes) {
                Some(n) => n,
                None => return false,
            };
        }
        summed == total_size
    }
}

impl FileMarkerRow {
    /// True iff `sha256` is a 64-character lowercase hex digest.
    #[must_use]
    pub fn has_valid_hash(&self) -> bool {
        self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }

    /// True iff this marker satisfies inline-file digest, label, and size bounds.
    #[must_use]
    pub fn fits_inline(&self) -> bool {
        let ok = |s: &Option<String>| s.as_ref().is_none_or(|l| l.len() <= MAX_INLINE_LABEL_BYTES);
        !self.missing
            && self.has_valid_hash()
            && ok(&self.name)
            && ok(&self.media_type)
            && usize::try_from(self.size_bytes).is_ok_and(|n| n <= MAX_INLINE_FILE_BYTES)
    }
}

/// Inline file payload row stored under `records/fi:<schema>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct InlineFileRow {
    pub marker: FileMarkerRow,
    pub data: String,
}

impl InlineFileRow {
    /// True iff the inline marker fits inline bounds and `data` has matching base64 length.
    #[must_use]
    pub fn is_well_formed(&self) -> bool {
        self.marker.fits_inline()
            && usize::try_from(self.marker.size_bytes)
                .is_ok_and(|size| self.data.len() == size.div_ceil(3) * 4)
    }
}

/// Members of a stored row that this build does not know. A row type that carries them keeps
/// them through every rewrite (`snapshot::LEVELS`); a new row has none.
pub type UnknownMembers = BTreeMap<String, Value>;

/// Record value row stored under `records/rk:<schema>:<key>` (version `v = 3`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct StoredRecordRow {
    pub v: u8,
    pub key: KeyValueRow,
    pub fields: BTreeMap<String, Value>,
    pub stamp: StampRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "RecordMetadataRow"))]
    pub meta: Option<RecordMetadataRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FileMarkerRow"))]
    pub file: Option<FileMarkerRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "PositionRow"))]
    pub file_version: Option<PositionRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FileMarkerRow"))]
    pub inline_file: Option<FileMarkerRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FileChunksRow"))]
    pub file_chunks: Option<FileChunksRow>,
    /// Members this build does not know, kept through every rewrite of the row.
    #[serde(flatten)]
    pub extra: UnknownMembers,
}

/// Applied delete tombstone stored under `records/ad:<schema>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AppliedDeleteRow {
    pub time_ms: u64,
    pub delete_position: PositionRow,
}

impl From<StampRow> for AppliedDeleteRow {
    fn from(stamp: StampRow) -> Self {
        Self {
            time_ms: stamp.time_ms,
            delete_position: stamp.position,
        }
    }
}

impl From<AppliedDeleteRow> for StampRow {
    fn from(delete: AppliedDeleteRow) -> Self {
        Self {
            time_ms: delete.time_ms,
            position: delete.delete_position,
        }
    }
}

/// Delete audit ledger entry stored under `records/dellog\0<ts:020>:<uuid>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordDeleteLedgerRow {
    pub verb: String,
    pub at: String,
    pub caller: String,
    pub schema: String,
    pub key_fingerprint: String,
    pub records_erased: u64,
    pub file_records_erased: u64,
}

/// Alternate-key index row stored under `records/ak:<key_id>:<value>:<primary>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AlternateEntryRow {
    pub primary: KeyValueRow,
    pub matched: KeyValueRow,
}
