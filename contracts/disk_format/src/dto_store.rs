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
#[serde(deny_unknown_fields)]
pub struct KeyValueRow {
    #[serde(default)]
    pub hash: Option<String>,
    #[serde(default)]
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

/// Optional metadata stored inside [`StoredRecordRow`] (`lastdb_model::portable_mutation::record_replacement::RecordMetadata`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RecordMetadataRow {
    pub source_file_name: Option<String>,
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

/// Record value row stored under `records/rk:<schema>:<key>` (version `v = 3`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredRecordRow {
    pub v: u8,
    pub key: KeyValueRow,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Value>,
    /// Legacy pre-marked-field alternate map accepted on read and omitted on write.
    #[serde(
        default,
        rename = "alternates",
        skip_serializing_if = "Option::is_none"
    )]
    pub old_alternates: Option<Value>,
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

/// Applied delete tombstone stored under `records/ad:<schema>:<key>` (`lastdb_model::portable_mutation::AppliedDelete`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppliedDeleteRow {
    pub authored_at_ms: u64,
    pub delete_position: PositionRow,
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
#[serde(deny_unknown_fields)]
pub struct AlternateEntryRow {
    pub primary: KeyValueRow,
    pub matched: KeyValueRow,
}

/// Monotonic author clock row stored under `metadata/mutation_author_clock:<stream>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AuthorClockRow {
    pub physical_nanos: u64,
    pub logical_counter: u64,
}

/// Change feed entry stored under `metadata/changes:<stream>:<seq>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ChangeFeedRow {
    pub s: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub h: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub d: bool,
}

/// Cloud upload scope embedded in [`SpoolUploadCheckpointRow`] (`cloud_backup_protocol::CloudScope`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudScopeRow {
    pub account_id: String,
    pub account_generation: String,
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

/// JSON header prefixed to each `accepted_entries/<sequence:020>` value.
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
    /// Legacy pre-marked-field alternate map accepted on read and omitted on write.
    #[serde(
        default,
        rename = "alternates",
        skip_serializing_if = "Option::is_none"
    )]
    pub old_alternates: Option<Value>,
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

/// Stream progress embedded in [`LocalAuthorRow`] (`lastdb_model::portable_mutation::StreamProgress`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StreamProgressRow {
    pub applied_through: u64,
    pub applied_through_ms: Option<u64>,
    pub uploaded_through: Option<u64>,
}

/// Local portable author row stored under `metadata/portable-local-author`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LocalAuthorRow {
    pub stream: String,
    pub progress: StreamProgressRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock_floor_ms: Option<u64>,
}

/// Replay stream head row stored under `metadata/signed-replay-head:<stream>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplayStreamHeadRow {
    pub seq: u64,
    pub hash: String,
    pub order: u64,
    #[serde(default)]
    pub frozen: bool,
}

/// Origin of a [`SchemaRetentionPolicyRow`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RetentionSourceRow {
    Operator,
    Manifest,
}

/// Schema retention policy row stored under `schema_states/\0retention_policy\0<schema>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionPolicyRow {
    pub ttl_seconds: u64,
    pub source: RetentionSourceRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overridden_manifest_ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hash_partitions: Vec<String>,
}
