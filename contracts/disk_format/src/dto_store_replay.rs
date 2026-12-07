//! Canonical on-disk KV row DTOs for signed-log replay state, alternate-key work,
//! schema catalog/retention tracking, and shared-database cited/proposal rows.
//!
//! All of these rows reside inside `disk-run` (`metadata`, `records`, `schema_states`)
//! and travel in snapshots.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dto_store::{DroppedOnRead, InlineFileRow, KeyValueRow, RecordMetadataRow};

/// Last-writer replay order stamp stored under `metadata/signed-replay-{winner,file-winner,inline-winner,delete-winner,drop-winner}:...`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplayStampRow {
    pub ordering_ms: u64,
    pub writer_key: String,
    pub writer_device: String,
    pub writer_seq: u64,
}

/// First write of a record's current live epoch (`metadata/signed-replay-created:record:<hash>`)
/// or live-epoch declaration stamp of a schema (`metadata/signed-replay-created:schema:<hash>` and
/// `metadata/signed-replay-created:schema-decl:<hash>:<ordering_ms_hex>:<writer_seq_hex>:<stream_sha256>`,
/// with `created_by` omitted).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplayCreationRow {
    pub stamp: ReplayStampRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
}

/// Winning record payload held under `metadata/signed-replay-fields:record:<hash>`
/// while a `file_required` record awaits its file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SavedReplayFieldsRow {
    pub fields: BTreeMap<String, Value>,
    #[serde(default, rename = "alternates", skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(with = "Option<Value>"))]
    pub old_alternates: DroppedOnRead,
    pub writer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<RecordMetadataRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordering_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_file: Option<InlineFileRow>,
}

/// Phase of an alternate-key background index work row (`records/ak:<WORK_ID>:<key_id>\0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum KeyWorkPhaseRow {
    /// Fill: count live records of the schema for progress reporting.
    Count,
    /// Fill: delete each entry that no record owns.
    Rows,
    /// Fill: write the entry of each record that lacks it.
    Records,
    /// Remove: delete every entry under the key id.
    Remove,
}

/// Background alternate-key fill/remove work row stored under `records/ak:<WORK_ID>:<key_id>\0`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeyWorkRow {
    pub id: String,
    pub schema: String,
    pub name: String,
    pub phase: KeyWorkPhaseRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    #[serde(default)]
    pub done: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
}

impl KeyWorkRow {
    /// Create a fresh alternate-key fill work row starting at [`KeyWorkPhaseRow::Count`].
    #[must_use]
    pub fn fill(schema: &str, name: &str, id: String) -> Self {
        Self::new(schema, name, id, KeyWorkPhaseRow::Count)
    }

    /// Create a fresh alternate-key removal work row starting at [`KeyWorkPhaseRow::Remove`].
    #[must_use]
    pub fn remove(schema: &str, name: &str, id: String) -> Self {
        Self::new(schema, name, id, KeyWorkPhaseRow::Remove)
    }

    /// True when this work row is filling an alternate key rather than removing it.
    #[must_use]
    pub fn is_fill(&self) -> bool {
        self.phase != KeyWorkPhaseRow::Remove
    }

    /// The `records` prefix of every alternate entry under this row's key id.
    #[must_use]
    pub fn entry_prefix(&self) -> String {
        format!("{}{}:", crate::kv::ALTERNATE_ENTRY_PREFIX, self.id)
    }

    fn new(schema: &str, name: &str, id: String, phase: KeyWorkPhaseRow) -> Self {
        Self {
            id,
            schema: schema.to_owned(),
            name: name.to_owned(),
            phase,
            after: None,
            done: 0,
            total: None,
        }
    }
}

/// Availability state stored under `schema_states/<schema>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub enum SchemaStateRow {
    #[default]
    Available,
    Blocked,
}

/// Retention age tracking row stored under `schema_states/\0retention_age\0...`
/// and `schema_states/\0retention_age_latest\0...`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionAgeRow {
    pub key: KeyValueRow,
    pub written_at: u64,
}

/// Retention hash-partition marker stored under `schema_states/\0retention_hash_partition\0...`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionHashPartitionRow {
    pub hash: String,
}

/// Member proposal idempotency row stored under `metadata/signed-log:share/mine/<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ShareMineRow {
    pub writer_seq: u64,
    pub entry_hash: String,
    pub body_sha256: String,
}

/// Cited entry stub stored under `metadata/signed-log:share/cited/<hash>`
/// and `metadata/signed-log:share/grant/<grantee>/<hash>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ShareStubRow {
    pub lamport: u64,
    pub node_key: String,
    pub device_id: String,
    pub publisher: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authored_at_ms: Option<u64>,
}

/// Sort order of a sorted field or one `order_by` part inside [`FieldKeyRow`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum FieldOrderRow {
    #[default]
    Ascending,
    LargestFirst,
}

/// One `order_by` part inside [`OrderByRow`]: either a bare field name or an explicit field + order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum OrderPartRow {
    Field(String),
    Ordered(OrderedFieldRow),
}

/// Explicit field and sort direction inside [`OrderPartRow::Ordered`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OrderedFieldRow {
    pub field: String,
    #[serde(default)]
    pub order: FieldOrderRow,
}

/// Alternate-key mark inside [`FieldKeyRow`]: either a boolean flag or an `order_by` specification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(untagged)]
pub enum AlternateKeyMarkRow {
    Flag(bool),
    Ordered(OrderByRow),
}

/// Ordered alternate-key specification inside [`AlternateKeyMarkRow::Ordered`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OrderByRow {
    pub order_by: Vec<OrderPartRow>,
}

/// Persisted field-key mark mirroring `schema_types::field_keys::FieldKey`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FieldKeyRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alternate_key: Option<AlternateKeyMarkRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sorted: Option<FieldOrderRow>,
}

/// Originating winning [`ReplayStampRow`] for each optional per-field metadata map
/// (`field_versions`, `field_declarations`, `field_classifications`,
/// `field_interest_categories`) plus inherited `field_types` narrowings and
/// `field_descriptions` inside [`SchemaReplayFieldWinnersRow`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FieldMetaStampsRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classification: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interest_category: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_type: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<ReplayStampRow>,
}

impl FieldMetaStampsRow {
    /// True when no optional per-field metadata stamp is recorded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.version.is_none()
            && self.declaration.is_none()
            && self.classification.is_none()
            && self.interest_category.is_none()
            && self.field_type.is_none()
            && self.description.is_none()
    }
}

/// Per-field replay stamp provenance stored under
/// `metadata/signed-replay-winner:schema-fields:<sha256(schema)>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaReplayFieldWinnersRow {
    #[serde(default)]
    pub fields: BTreeMap<String, ReplayStampRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<ReplayStampRow>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deferred_keys: BTreeMap<String, FieldKeyRow>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub meta: BTreeMap<String, FieldMetaStampsRow>,
}
