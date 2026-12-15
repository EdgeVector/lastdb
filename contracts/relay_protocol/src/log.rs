//! `log.append`, `log.read`, `log.streams` and `log.trim`.

use std::collections::BTreeMap;

use mutation_log::SignedEntry;
use serde::{Deserialize, Serialize};

/// `log.append`: signed entries on the caller's streams, or one log segment on the caller's
/// stream. A request: the untagged variants require exactly one body form, reject `null`, and
/// deny unknown siblings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged, deny_unknown_fields)]
pub enum LogAppendRequest {
    /// The append contains inline entries.
    Entries {
        /// The database, 64 lowercase hex.
        database_id: String,
        /// Signed entries in stream order, each its frame in base64url without padding.
        entries: Vec<SignedEntry>,
    },
    /// The append contains one log segment.
    Segment {
        /// The database, 64 lowercase hex.
        database_id: String,
        /// A log segment: entries whose bytes the caller put on the relay as one blob.
        segment: SegmentAppend,
    },
}

/// What a `log.append` carries.
#[derive(Clone, Copy, Debug)]
pub enum AppendBody<'a> {
    /// Inline signed entries.
    Entries(&'a [SignedEntry]),
    /// One log segment.
    Segment(&'a SegmentAppend),
}

impl LogAppendRequest {
    /// An append of inline entries.
    #[must_use]
    pub const fn entries(database_id: String, entries: Vec<SignedEntry>) -> Self {
        Self::Entries {
            database_id,
            entries,
        }
    }

    /// An append of one log segment.
    #[must_use]
    pub const fn segment(database_id: String, segment: SegmentAppend) -> Self {
        Self::Segment {
            database_id,
            segment,
        }
    }

    /// The database named by this append.
    #[must_use]
    pub fn database_id(&self) -> &str {
        match self {
            Self::Entries { database_id, .. } | Self::Segment { database_id, .. } => database_id,
        }
    }

    /// The entries or the segment.
    #[must_use]
    pub fn body(&self) -> AppendBody<'_> {
        match self {
            Self::Entries { entries, .. } => AppendBody::Entries(entries),
            Self::Segment { segment, .. } => AppendBody::Segment(segment),
        }
    }
}

/// A log segment in a `log.append`: the signed entries `first_seq` through `last_seq` of the
/// caller's `stream`, whose bytes are the blob `sha256` (each entry's frame after its
/// 4-byte big-endian length, in order). The blob is committed through `blob.put` before the append.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SegmentAppend {
    /// The stream, 64 lowercase hex.
    pub stream: String,
    /// The first entry's sequence number, at least 1.
    pub first_seq: u64,
    /// The last entry's sequence number, at least `first_seq`.
    pub last_seq: u64,
    /// The entry id of entry `last_seq`, 64 lowercase hex.
    pub last_entry_id: String,
    /// The SHA-256 of the blob, 64 lowercase hex.
    pub blob_id: String,
    /// The length of the blob, at least 1.
    pub bytes: u64,
}

impl SegmentAppend {
    /// How many entries the segment holds.
    #[must_use]
    pub const fn count(&self) -> u64 {
        self.last_seq
            .saturating_sub(self.first_seq)
            .saturating_add(1)
    }
}

/// The answer to a `log.append`, counted in entries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LogAppendAnswer {
    /// Entries of this call the relay now holds, counting those it held already; for a segment,
    /// the entries the segment holds. Equal to the entries sent when the call succeeds.
    pub stored: u64,
    /// Present and true when some or all of the entries were on the relay already. They count in
    /// `stored`, but nothing was written or charged for them.
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub duplicate: bool,
}

/// `log.read`: one signer's entries, from `from_seq` of one stream or across every
/// stream, or the page after `cursor`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogReadRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// The signer, 64 lowercase hex. Required without `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer: Option<String>,
    /// One stream, 64 lowercase hex. Without it, every stream of the signer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<String>,
    /// The first sequence number to read (default 1). A read of one stream from a
    /// position a trim dropped answers 410 `trimmed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_seq: Option<u64>,
    /// The `cursor` of the previous page; it carries the signer, the stream and the position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// At most this many items (an entry or a segment each).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// One page of a `log.read`. A page stops before the answer would pass 6 MB, so a short page is
/// not the end of a stream: the reader follows `cursor`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LogReadAnswer {
    /// The entries in stream order; a stored segment stands in its place as one item.
    pub entries: Vec<ReadItem>,
    /// Present when more may follow: pass it as `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// One item of a `log.read` page, tagged by `kind`: `{"kind": "entry", "entry": <frame>}` or
/// `{"kind": "segment", "segment": {...}}`. A reader skips an item of a kind it does not know
/// ([`ReadItem::Unknown`]): its stream reads as having a gap there, so the reader stops that
/// stream at it, as at any gap, until an upgrade reads the item. An entry whose frame is of a
/// format this build does not know (`mutation_log::FrameError::UnknownFormat`) reads the same
/// way: it is applied nowhere and its stream waits there until a build that knows the format
/// reads it. Members of an item that this build does not know are ignored.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReadItem {
    /// One signed entry (boxed: the enum would otherwise trip `large_enum_variant`).
    Entry {
        /// The entry: its frame in base64url without padding.
        entry: Box<SignedEntry>,
    },
    /// A stored log segment, in its place in the stream.
    Segment {
        /// The segment and a presigned download of its blob.
        segment: SegmentRef,
    },
    /// An item of a kind this build does not know. A relay never sends it; a reader skips it.
    #[serde(other)]
    Unknown,
}

impl<'de> Deserialize<'de> for ReadItem {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// The members of any item: a reader takes the ones of its kind and ignores the rest.
        #[derive(Deserialize)]
        struct Raw {
            kind: String,
            #[serde(default)]
            entry: Option<String>,
            #[serde(default)]
            segment: Option<SegmentRef>,
        }
        let raw = Raw::deserialize(deserializer)?;
        match raw.kind.as_str() {
            "entry" => {
                let text = raw
                    .entry
                    .ok_or_else(|| serde::de::Error::missing_field("entry"))?;
                match SignedEntry::from_text(&text) {
                    Ok(entry) => Ok(Self::Entry {
                        entry: Box::new(entry),
                    }),
                    Err(mutation_log::EntryReadError::Invalid(
                        mutation_log::FrameError::UnknownFormat(_),
                    )) => Ok(Self::Unknown),
                    Err(error) => Err(serde::de::Error::custom(error)),
                }
            }
            "segment" => Ok(Self::Segment {
                segment: raw
                    .segment
                    .ok_or_else(|| serde::de::Error::missing_field("segment"))?,
            }),
            _ => Ok(Self::Unknown),
        }
    }
}

/// A stored log segment as `log.read` names it, with the `blob.get` answer for its blob. The
/// reader checks that the blob holds exactly entries `first_seq` through `last_seq` of the
/// stream, in order, and that the id of the last one is `last_entry_id`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SegmentRef {
    /// The signer, 64 lowercase hex.
    pub signer: String,
    /// The stream, 64 lowercase hex.
    pub stream: String,
    /// The first entry's sequence number.
    pub first_seq: u64,
    /// The last entry's sequence number.
    pub last_seq: u64,
    /// The entry id of entry `last_seq`, 64 lowercase hex.
    pub last_entry_id: String,
    /// The SHA-256 of the blob, 64 lowercase hex.
    pub blob_id: String,
    /// The length of the blob.
    pub bytes: u64,
    /// Presigned GET of the blob.
    pub url: String,
    /// Headers to send with the GET, exactly as given.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// When `url` stops working, unix milliseconds.
    pub expires_at_ms: u64,
}

/// `log.streams`: contiguous stream heads for a signer, or for the whole database when the owner requests it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogStreamsRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// Select one signer. Only the owner can omit this to list all signers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer: Option<String>,
}

/// The answer to a `log.streams`. A signer with no stream gets an empty list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LogStreamsAnswer {
    /// Streams sorted by signer and stream. A stream whose entry 1 is not stored is not listed.
    pub streams: Vec<StreamHead>,
}

/// One stream and its contiguous head.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StreamHead {
    /// Stream signer when listing the entire database. Implicit in a request for one signer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer: Option<String>,
    /// The stream, 64 lowercase hex.
    pub stream: String,
    /// The highest sequence number such that every one from 1 up to it is stored.
    pub head_seq: u64,
    /// The entry id of entry `head_seq`, 64 lowercase hex.
    pub head_entry_id: String,
}

/// `log.changed`: one version for each named database, so a reader can skip the databases that
/// did not change since its last turn. The first database is the one the request headers name.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogChangedRequest {
    /// The first database of `databases`, 64 lowercase hex. The header repeats it.
    pub database_id: String,
    /// The databases, 64 lowercase hex, at most [`crate::MAX_CHANGED_DATABASES`], no repeats,
    /// `database_id` first.
    pub databases: Vec<String>,
}

/// The answer to a `log.changed`, one item for each requested database in request order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LogChangedAnswer {
    /// The versions, in the order of the request.
    pub databases: Vec<DatabaseVersion>,
}

/// The version of one database.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DatabaseVersion {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// [`database_version`] of every stream head the relay stores for the database. Absent when
    /// the caller may not read the database or the relay holds no such database: the caller
    /// then runs its normal turn for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// The version of a database: SHA-256, 64 lowercase hex, over one line
/// `<signer>:<stream>:<head_seq>:<head_entry_id>\n` for each stream head, sorted by signer and
/// stream. It changes whenever any stream of the database gains an entry, and only then.
#[must_use]
pub fn database_version(heads: &[StreamHead]) -> String {
    use sha2::{Digest, Sha256};
    let mut lines: Vec<String> = heads
        .iter()
        .map(|head| {
            format!(
                "{}:{}:{}:{}\n",
                head.signer.as_deref().unwrap_or(""),
                head.stream,
                head.head_seq,
                head.head_entry_id
            )
        })
        .collect();
    lines.sort();
    let mut hash = Sha256::new();
    for line in &lines {
        hash.update(line.as_bytes());
    }
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `log.trim`: drop what the `snapshot` entry at `seq` of `stream` covers.
/// Only the database owner can trim.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogTrimRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// The snapshot stream, 64 lowercase hex.
    pub stream: String,
    /// The sequence number of the snapshot entry.
    pub seq: u64,
}

/// The answer to a `log.trim`. A call does a bounded amount of work; the caller repeats while
/// `done` is false and adds the counts of every answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LogTrimAnswer {
    /// Nothing more to drop.
    pub done: bool,
    /// Entries this call dropped, those of dropped segments included.
    pub entries_deleted: u64,
    /// The stored length of the inline entries this call dropped.
    pub released_bytes: u64,
}
