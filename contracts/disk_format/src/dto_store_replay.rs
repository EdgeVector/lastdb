//! Canonical on-disk KV row DTOs for signed-log replay state, alternate-key work,
//! schema catalog/retention tracking, and shared-database cited/proposal rows.
//!
//! All of these rows reside inside `records` (`metadata`, `records`, `schema_states`)
//! and travel in snapshots.

mod repair;

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dto_store::{InlineFileRow, KeyValueRow, RecordMetadataRow, UnknownMembers};

/// Last-writer replay order stamp stored under `metadata/signed-replay-{winner,file-winner,inline-winner,delete-winner,drop-winner}:...`.
///
/// Equality and order are of the four known members only, in their declared order: the
/// unknown members a newer build wrote are kept but never decide a winner.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReplayStampRow {
    pub time_ms: u64,
    pub signer: String,
    pub stream: String,
    pub seq: u64,
    /// Members this build does not know, kept through every rewrite of the row.
    #[serde(flatten)]
    pub extra: UnknownMembers,
}

impl ReplayStampRow {
    /// A stamp with no unknown members.
    #[must_use]
    pub fn new(time_ms: u64, signer: String, stream: String, seq: u64) -> Self {
        Self {
            time_ms,
            signer,
            stream,
            seq,
            extra: UnknownMembers::new(),
        }
    }

    fn known(&self) -> (u64, &str, &str, u64) {
        (self.time_ms, &self.signer, &self.stream, self.seq)
    }
}

impl PartialEq for ReplayStampRow {
    fn eq(&self, other: &Self) -> bool {
        self.known() == other.known()
    }
}

impl Eq for ReplayStampRow {}

impl PartialOrd for ReplayStampRow {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ReplayStampRow {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.known().cmp(&other.known())
    }
}

/// First write of a record's current live epoch (`metadata/signed-replay-created:record:<hash>`)
/// or live-epoch declaration stamp of a schema (`metadata/signed-replay-created:schema:<hash>` and
/// `metadata/signed-replay-created:schema-decl:<hash>:<time_ms_hex>:<seq_hex>:<stream_sha256>`,
/// with `created_by` omitted).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReplayCreationRow {
    pub stamp: ReplayStampRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub created_by: Option<String>,
}

/// Winning record payload held under `metadata/signed-replay-fields:record:<hash>`
/// while a `file_required` record awaits its file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SavedReplayFieldsRow {
    pub fields: BTreeMap<String, Value>,
    pub writer: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub created_by: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "RecordMetadataRow"))]
    pub meta: Option<RecordMetadataRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub time_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "InlineFileRow"))]
    pub inline_file: Option<InlineFileRow>,
    /// Members this build does not know, kept through every rewrite of the row.
    #[serde(flatten)]
    pub extra: UnknownMembers,
}

/// Phase of an alternate-key background index work row (`records/ak:<WORK_ID>:<key_id>\0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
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

read_stored_enum!(KeyWorkPhaseRow, "key work phase", {
    "count" => Count,
    "rows" => Rows,
    "records" => Records,
    "remove" => Remove,
});

/// Background alternate-key fill/remove work row stored under `records/ak:<WORK_ID>:<key_id>\0`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct KeyWorkRow {
    pub id: String,
    pub schema: String,
    pub name: String,
    pub phase: KeyWorkPhaseRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub after: Option<String>,
    pub done: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub total: Option<u64>,
    /// Members this build does not know, kept through every rewrite of the row.
    #[serde(flatten)]
    pub extra: UnknownMembers,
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
            extra: UnknownMembers::new(),
        }
    }
}

/// Availability state stored under `schema_states/<schema>`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub enum SchemaStateRow {
    #[default]
    Available,
    Blocked,
}

read_stored_enum!(SchemaStateRow, "schema state", {
    "Available" => Available,
    "Blocked" => Blocked,
});

/// Retention age tracking row stored under `schema_states/\0retention_age\0...`
/// and `schema_states/\0retention_age_latest\0...`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRetentionAgeRow {
    pub key: KeyValueRow,
    // Seconds since the Unix epoch. A plain comment: a doc comment is a schema
    // description, and it would change the disk format manifest and so the home format.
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
    pub seq: u64,
    pub entry_id: String,
    pub body_sha256: String,
}

/// Cited entry stub stored under `metadata/signed-log:share/cited/<hash>`
/// and `metadata/signed-log:share/grant/<grantee>/<hash>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ShareStubRow {
    pub time_ms: u64,
    pub signer: String,
    pub stream: String,
    pub owner: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Value"))]
    pub grant: Option<Value>,
    /// True for a member proposal: an owner write may accept it by its entry id.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub proposal: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub seq: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub grant_time_ms: Option<u64>,
}

/// Sort order of a sorted field or one `order_by` part inside [`FieldKeyRow`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum FieldOrderRow {
    #[default]
    Ascending,
    LargestFirst,
    /// Reader only. Never reinterpret a new order as ascending.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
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
pub struct OrderedFieldRow {
    pub field: String,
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
pub struct OrderByRow {
    pub order_by: Vec<OrderPartRow>,
}

/// Persisted field-key mark mirroring `schema_types::field_keys::FieldKey`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FieldKeyRow {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "AlternateKeyMarkRow"))]
    pub alternate_key: Option<AlternateKeyMarkRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FieldOrderRow"))]
    pub sorted: Option<FieldOrderRow>,
}

/// Originating winning [`ReplayStampRow`] for each optional per-field metadata map
/// (`field_versions`, `field_declarations`, `field_classifications`,
/// `field_interest_categories`) plus inherited `field_types` narrowings and
/// `field_descriptions` inside [`SchemaReplayFieldWinnersRow`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct FieldMetaStampsRow {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub version: Option<ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub declaration: Option<ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub classification: Option<ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub interest_category: Option<ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub field_type: Option<ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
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
    pub fields: BTreeMap<String, ReplayStampRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ReplayStampRow"))]
    pub purpose: Option<ReplayStampRow>,
    pub deferred_keys: BTreeMap<String, FieldKeyRow>,
    pub meta: BTreeMap<String, FieldMetaStampsRow>,
}
