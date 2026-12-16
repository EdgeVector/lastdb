//! The schema definition on the wire: the declared schema an app sends, the stored
//! definition the node returns, and the schema listing rows.
//!
//! A declaration names each field once: `fields` maps a name to its type, key mark and
//! description. A stored definition keeps the list form the node stores.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::owner_db::DbRetentionPolicy;
use crate::tags::ConstFalse;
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

// The definition parts live in their own module; this path keeps them under `schema_def`.
pub use crate::schema_parts::*;

/// A declared schema. `fields` maps each field name to its type, key mark and description.
/// record_keys is required; the layout follows from record_keys.primary.kind. A declaration
/// does not carry the schema id, the field hashes or owner_app_id: the node computes them.
/// The schema id depends only on the name, the primary key, each field's name and type, and
/// file_required, so the same declaration gives the same id in this form as in the old list form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DatabasesSchema {
    #[cfg_attr(feature = "schema", schemars(with = "SchemaNameText"))]
    pub name: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub descriptive_name: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub purpose_statement: Option<String>,
    pub record_keys: SchemaRecordKeys,
    /// Records carry a file. Omitted when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub file_required: bool,
    /// Each field by name. Field names are nonempty and contain no whitespace, control
    /// characters, commas or colons; "__record" is reserved.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, DeclaredField>,
}

/// One declared field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DeclaredField {
    #[serde(rename = "type")]
    pub field_type: SchemaFieldValueType,
    /// The field's alternate-key or sort mark. Omitted when the field has none.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldKey"))]
    pub key: Option<SchemaFieldKey>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub classifications: Vec<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub interest_category: Option<String>,
    /// The canonical field version. Omitted: 1.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub version: Option<u32>,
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
        #[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
        pub struct $name {
            #[cfg_attr(feature = "schema", schemars(with = "SchemaNameText"))]
            pub name: String,
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub descriptive_name: Option<String>,
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub purpose_statement: Option<String>,
            pub schema_type: SchemaType,
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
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
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "String"))]
            pub identity_hash: Option<String>,
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
            #[cfg_attr(feature = "schema", schemars(with = "u32"))]
            pub identity_hash_algo_version: Option<u32>,
            #[serde(default, deserialize_with = "crate::some")]
            #[serde(skip_serializing_if = "Option::is_none")]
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
#[serde(rename_all = "snake_case")]
pub enum SchemaState {
    #[default]
    Available,
    Blocked,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

stored_definition! {
    /// GET /api/v2/schema/{name}: the stored definition with its state.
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum AlternateKeyFill {
    Ready,
    Filling,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The state of one alternate key, by the marked field name a read gives in via.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaAlternateKeyState {
    pub state: AlternateKeyFill,
    /// Records the fill walked. Only while filling.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub records_done: Option<u64>,
    /// Live records when the fill began. Only while filling, once counted.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub records_total: Option<u64>,
}

stored_definition! {
    /// One schema of GET /api/v2/schemas and of the databases schemas action. Without
    /// include_full only name, descriptive_name, purpose_statement, schema_type, record_keys,
    /// fields, identity_hash, owner_app_id and state come from the definition; include_full
    /// adds the other definition fields.
    pub struct SchemaListRow {
        /// The field marks. With include_full it is the definition's map (omitted when empty); with include_definition_ids it is always present (null when the schema is not loaded).
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "Nullable<BTreeMap<String, SchemaFieldKey>>"))]
        pub field_keys: Option<Option<BTreeMap<String, SchemaFieldKey>>>,
        pub state: SchemaState,
        /// With include_definition_ids. The portable definition id, 64 lowercase hex characters; null when it cannot be computed.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "DefinitionIdText"))]
        pub definition_id: Option<Option<String>>,
        /// With include_definitions. The wire form the definition id hashes; null when the schema is not loaded.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::types::present")]
        #[cfg_attr(feature = "schema", schemars(with = "Nullable<SchemaDefinition>"))]
        pub definition: Option<Option<SchemaDefinition>>,
        /// Present when the schema has alternate keys.
        #[serde(default, deserialize_with = "crate::some")]
        #[serde(skip_serializing_if = "Option::is_none")]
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum RetentionChange {
    Unchanged,
    Shortened,
    Lengthened,
    New,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// What a declaration did to the schema's retention policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum RetentionStatus {
    Applied,
    Updated,
    Unchanged,
    OperatorOverride,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The manifest retention the declaration applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppDeclareRetentionApplied {
    pub ttl_ms: u64,
    pub source: RetentionSourceManifest,
    pub anchor: String,
    pub change: RetentionChange,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub previous_ttl_ms: Option<u64>,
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct AppDeclareRetentionStillRunning {
    pub declared: ConstFalse,
    pub status: RetentionStillRunning,
    pub ttl_ms: u64,
    pub anchor: String,
    pub warnings: Vec<String>,
}

/// The retention result of a declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum AppDeclareRetention {
    Applied(AppDeclareRetentionApplied),
    StillRunning(AppDeclareRetentionStillRunning),
}
