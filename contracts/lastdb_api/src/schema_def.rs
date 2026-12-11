//! The schema definition on the wire: the declared schema an app sends, the stored
//! definition the node returns, and the schema listing rows.
//!
//! A declaration uses the stored list form: `fields` is a list of names and each field's
//! type is in `field_types`. The field-object form is not part of the contract.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::owner_db::DbRetentionPolicy;
use crate::tags::{ConstFalse, EmptyObject, NullValue};
#[cfg(feature = "schema")]
use crate::types::Nullable;

const fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(feature = "schema")]
struct SchemaNameText;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SchemaNameText {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SchemaNameText".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "description": "Schema name: <namespace>/<local> or a bare local name."
        })
    }
}

#[cfg(feature = "schema")]
struct DefinitionIdText;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for DefinitionIdText {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DefinitionIdText".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": ["string", "null"], "pattern": "^[0-9a-f]{64}$" })
    }
}

/// A field type. A bare name, or a one-key object for Array, Map, Object and OneOf.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum SchemaFieldValueType {
    String,
    Integer,
    Float,
    Number,
    Boolean,
    Null,
    Any,
    Date,
    DateTime,
    /// Array of the element type.
    Array(Box<Self>),
    /// Object with any keys and values of this type.
    Map(Box<Self>),
    /// Object with these named fields; a missing field is checked as null.
    Object(BTreeMap<String, Self>),
    /// A value that matches any one variant.
    OneOf(Vec<Self>),
}

/// Stored schema layout. A declaration accepts only Hash and HashRange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum SchemaType {
    Single,
    Hash,
    Range,
    HashRange,
}

/// The layout a declaration may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum DeclaredSchemaType {
    Hash,
    HashRange,
}

/// The kind of a primary key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SchemaRecordKeyKind {
    Hash,
    HashRange,
}

/// The primary key of a schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaRecordKeyDefinition {
    pub kind: SchemaRecordKeyKind,
    /// Omitted when false. A primary key cannot allow an absent address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ConstFalse"))]
    pub allow_absent: Option<ConstFalse>,
    /// Required for hash_range, refused for hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldValueType"))]
    pub range_type: Option<SchemaFieldValueType>,
}

/// Explicit record keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaRecordKeys {
    pub primary: SchemaRecordKeyDefinition,
    /// Named alternate keys are removed. Input: omit it or send {}. Output: always {}.
    #[serde(default)]
    pub alternates: EmptyObject,
}

/// The order of a sorted field, or of one order_by part.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SchemaFieldOrder {
    #[default]
    Ascending,
    /// The largest value first. For a time that is the newest first.
    LargestFirst,
}

/// One order_by part with its order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaOrderedField {
    pub field: String,
    /// Default ascending.
    #[serde(default)]
    pub order: SchemaFieldOrder,
}

/// One order_by part: a field name (ascending), or a field with its order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum SchemaOrderPart {
    Field(String),
    Ordered(SchemaOrderedField),
}

/// The fields that order the records under one value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaOrderBy {
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = 8)))]
    pub order_by: Vec<SchemaOrderPart>,
}

/// true finds records by the field's value; an order_by object also orders them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum SchemaAlternateKeyMark {
    Flag(bool),
    Ordered(SchemaOrderBy),
}

/// The mark of one field. A field is an alternate key or sorted, not both. At most 16 marked fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaFieldKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaAlternateKeyMark"))]
    pub alternate_key: Option<SchemaAlternateKeyMark>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldOrder"))]
    pub sorted: Option<SchemaFieldOrder>,
}

/// The declared schema in the stored list form: fields is a list of names and each field's
/// type is in field_types. record_keys is required. The node recomputes identity_hash and
/// identity_hash_algo_version and sets owner_app_id to the namespace; seed-system refuses
/// owner_app_id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabasesSchema {
    #[cfg_attr(feature = "schema", schemars(with = "SchemaNameText"))]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub descriptive_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub purpose_statement: Option<String>,
    /// Optional; when omitted it is inferred from record_keys.primary.kind. Must match it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DeclaredSchemaType"))]
    pub schema_type: Option<DeclaredSchemaType>,
    pub record_keys: SchemaRecordKeys,
    /// Records carry a file. Omitted when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub file_required: bool,
    /// The field names, each with an entry in field_types. Field names are nonempty and contain no whitespace, control characters, commas or colons; "__record" is reserved.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_classifications: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_descriptions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_interest_categories: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_types: BTreeMap<String, SchemaFieldValueType>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_keys: BTreeMap<String, SchemaFieldKey>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_hashes: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_versions: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_declarations: BTreeMap<String, String>,
    /// Ignored on declare: the node recomputes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub identity_hash: Option<String>,
    /// Ignored on declare: the node recomputes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub identity_hash_algo_version: Option<u32>,
    /// Ignored on declare: the node sets it to the namespace. Must be absent on seed-system.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub owner_app_id: Option<String>,
}

/// Declare a stored definition struct: the fields every stored form shares, then `$extra`.
/// `field_keys` is not shared: a listing row sends it as null when the schema is not loaded.
macro_rules! stored_definition {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $($extra:tt)*
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[serde(deny_unknown_fields)]
        pub struct $name {
            #[cfg_attr(feature = "schema", schemars(with = "SchemaNameText"))]
            pub name: String,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub descriptive_name: Option<String>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub purpose_statement: Option<String>,
            pub schema_type: SchemaType,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "SchemaRecordKeys"))]
            pub record_keys: Option<SchemaRecordKeys>,
            /// Records carry a file. Omitted when false.
            #[serde(default, skip_serializing_if = "is_false")]
            pub file_required: bool,
            /// The field names; null when the definition has none.
            #[cfg_attr(feature = "schema", schemars(with = "Nullable<Vec<String>>"))]
            pub fields: Option<Vec<String>>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_classifications: BTreeMap<String, Vec<String>>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_descriptions: BTreeMap<String, String>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_interest_categories: BTreeMap<String, String>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_types: BTreeMap<String, SchemaFieldValueType>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_hashes: BTreeMap<String, String>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_versions: BTreeMap<String, u32>,
            #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
            pub field_declarations: BTreeMap<String, String>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub identity_hash: Option<String>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "u32"))]
            pub identity_hash_algo_version: Option<u32>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub owner_app_id: Option<String>,
            $($extra)*
        }
    };
}

stored_definition! {
    /// A stored schema definition as the node serializes it. Empty maps, false file_required
    /// and absent options are omitted.
    pub struct SchemaDefinition {
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        pub field_keys: BTreeMap<String, SchemaFieldKey>,
    }
}

/// Whether a schema may be used.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum SchemaState {
    #[default]
    Available,
    Blocked,
}

stored_definition! {
    /// GET /api/schema/{name}: the stored definition with its state.
    pub struct SchemaWithState {
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        pub field_keys: BTreeMap<String, SchemaFieldKey>,
        pub state: SchemaState,
    }
}

/// The fill state of one alternate key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AlternateKeyFill {
    Ready,
    Filling,
}

/// The state of one alternate key, by the marked field name a read gives in via.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SchemaAlternateKeyState {
    pub state: AlternateKeyFill,
    /// Records the fill walked. Only while filling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub records_done: Option<u64>,
    /// Live records when the fill began. Only while filling, once counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub records_total: Option<u64>,
}

stored_definition! {
    /// One schema of GET /api/schemas and of the databases schemas action. Without
    /// include_full only name, descriptive_name, purpose_statement, schema_type, record_keys,
    /// fields, identity_hash, owner_app_id and state come from the definition; include_full
    /// adds the other definition fields.
    pub struct SchemaListRow {
        /// The field marks. With include_full it is the definition's map (omitted when empty); with include_definition_ids it is always present (null when the schema is not loaded).
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "Nullable<BTreeMap<String, SchemaFieldKey>>"))]
        pub field_keys: Option<Option<BTreeMap<String, SchemaFieldKey>>>,
        pub state: SchemaState,
        /// Always null: the listing does not count records.
        pub record_count: NullValue,
        /// Always null.
        pub has_data: NullValue,
        /// With include_definition_ids. The portable definition id, 64 lowercase hex characters; null when it cannot be computed.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "DefinitionIdText"))]
        pub definition_id: Option<Option<String>>,
        /// With include_definitions. The wire form the definition id hashes; null when the schema is not loaded.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "Nullable<SchemaDefinition>"))]
        pub definition: Option<Option<SchemaDefinition>>,
        /// Present when the schema has alternate keys.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "schema", schemars(with = "BTreeMap<String, SchemaAlternateKeyState>"))]
        pub key_states: Option<BTreeMap<String, SchemaAlternateKeyState>>,
    }
}

define_literal_tag!(const RetentionSourceManifest = "manifest");
define_literal_tag!(const RetentionStillRunning = "manifest_policy_still_running");

/// How a declaration changed the manifest TTL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RetentionChange {
    Unchanged,
    Shortened,
    Lengthened,
    New,
}

/// What a declaration did to the schema's retention policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RetentionStatus {
    Applied,
    Updated,
    Unchanged,
    OperatorOverride,
}

/// The manifest retention the declaration applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppDeclareRetentionApplied {
    pub ttl_seconds: u64,
    pub source: RetentionSourceManifest,
    pub anchor: String,
    pub change: RetentionChange,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub previous_ttl_seconds: Option<u64>,
    pub age_rule: String,
    pub warnings: Vec<String>,
    pub existing_records_may_expire: bool,
    pub shortened: bool,
    pub confirmed_expire_existing: bool,
    pub status: RetentionStatus,
    pub effective: DbRetentionPolicy,
    pub notes: Vec<String>,
}

/// The manifest no longer declares a retention, but an earlier manifest TTL is still in force.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AppDeclareRetentionStillRunning {
    pub declared: ConstFalse,
    pub status: RetentionStillRunning,
    pub ttl_seconds: u64,
    pub anchor: String,
    /// Always empty.
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = 0)))]
    pub notes: Vec<String>,
    pub warnings: Vec<String>,
    pub blocked: NullValue,
}

/// The retention result of a declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum AppDeclareRetention {
    Applied(AppDeclareRetentionApplied),
    StillRunning(AppDeclareRetentionStillRunning),
}
