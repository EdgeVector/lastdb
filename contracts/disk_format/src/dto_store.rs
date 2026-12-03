//! Canonical on-disk KV row JSON schemas for `records`, `metadata`,
//! `schema_states`, `accepted_entries`, and `accepted_state` collections.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Primary or alternate record key (`hash` / `range`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct KeyValueRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
}

/// Logical stream position (`source_stream`, `sequence`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PositionRow {
    pub source_stream: String,
    pub sequence: u64,
}

/// Last-writer-wins record stamp (`authored_at_ms`, `position`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StampRow {
    pub authored_at_ms: u64,
    pub position: PositionRow,
}

/// Optional metadata map stored inside [`StoredRecordRow`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordMetadataRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// File attachment marker inside [`StoredRecordRow`] and [`InlineFileRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FileMarkerRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    pub size_bytes: u64,
    pub sha256: String,
}

/// Inline file payload row stored under `records/fi:<schema>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct InlineFileRow {
    pub marker: FileMarkerRow,
    pub data: String,
}

/// Record value row stored under `records/r:<schema>:<key>` (version `v = 3`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredRecordRow {
    pub v: u8,
    pub key: KeyValueRow,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Value>,
    pub stamp: StampRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<RecordMetadataRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<FileMarkerRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_version: Option<PositionRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<FileMarkerRow>,
}

/// Applied delete tombstone stored under `records/ad:<schema>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppliedDeleteRow {
    pub stamp: StampRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutation_id: Option<String>,
}

/// Delete ledger entry stored under `records/dl:<schema>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordDeleteLedgerRow {
    pub schema_name: String,
    pub key_value: KeyValueRow,
    pub deleted_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutation_id: Option<String>,
}

/// Alternate-key index row stored under `records/ak:<schema>:<index>:<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AlternateEntryRow {
    pub primary_key: KeyValueRow,
    pub stamp: StampRow,
}

/// Monotonic author clock row stored under `metadata/author_clock:<stream>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AuthorClockRow {
    pub last_authored_at_ms: u64,
    pub last_sequence: u64,
}

/// Change feed entry stored under `metadata/changes:<seq>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ChangeFeedRow {
    pub seq: u64,
    pub schema: String,
    pub key: KeyValueRow,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub at_ms: u64,
}

/// Cloud upload scope embedded in [`SpoolUploadCheckpointRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudScopeRow {
    pub account_id: String,
    pub generation: u64,
}

/// Confirmed upload checkpoint inside [`SpoolStateRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SpoolUploadCheckpointRow {
    pub scope: CloudScopeRow,
    pub environment: String,
    pub database_id: String,
    pub device_id: String,
    pub writer_key: String,
    pub writer_seq: u64,
    pub spool_through: u64,
}

/// Spool durable state row stored under `accepted_state/state` (`version = 2`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SpoolStateRow {
    pub version: u16,
    pub opened_frontier: u64,
    pub acked: u64,
    pub snapshot_required: bool,
    pub upload: Option<SpoolUploadCheckpointRow>,
}

/// JSON header prefixed to each `accepted_entries/<be_u64>` value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SpoolEntryMetaRow {
    pub sequence: u64,
    pub file_sha256: Option<String>,
    pub file_bytes: u64,
}

/// File attachment section inside [`AcceptedBodyRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcceptedFileSectionRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sealed_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    pub cleared: bool,
}

/// Inline attachment section inside [`AcceptedBodyRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcceptedInlineSectionRow {
    pub cleared: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker: Option<FileMarkerRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
}

/// Canonical plaintext body sealed inside each signed log entry (`version = 1`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcceptedBodyRow {
    pub version: u16,
    pub mutation_id: String,
    pub kind: String,
    pub schema: String,
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<KeyValueRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<BTreeMap<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<AcceptedFileSectionRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<AcceptedInlineSectionRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<Value>,
}

/// Local signing author row stored under `metadata/signed-log:author`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LocalAuthorRow {
    pub database_id: String,
    pub writer_key: String,
    pub device_id: String,
    pub head_seq: u64,
    pub head_hash: String,
}

/// Replay stream head row stored under `metadata/replay:head:<stream>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplayStreamHeadRow {
    pub seq: u64,
    pub hash: String,
}

/// Schema retention policy row stored under `schema_states/\0ret:policy:<schema>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionPolicyRow {
    pub ttl_seconds: u64,
    pub source: String,
    pub updated_at: u64,
}
