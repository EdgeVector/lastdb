//! The value of a `schemas` row: one schema definition as the node stores it.
//!
//! `schema_types` converts its definition type to and from [`SchemaRow`]
//! (`schema_types::stored`). The row has one form: every map and flag is present, and an
//! optional member is absent or present, never null.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::dto_store::UnknownMembers;

use crate::dto_store_replay::FieldKeyRow;

/// The key layout of a schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub enum SchemaTypeRow {
    Hash,
    HashRange,
    /// Reader only. Leave the original row untouched until a newer node can use it.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The type of a field value or of a range.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub enum FieldTypeRow {
    String,
    Integer,
    Float,
    Number,
    Boolean,
    Null,
    Array(Box<Self>),
    Map(Box<Self>),
    Object(BTreeMap<String, Self>),
    OneOf(Vec<Self>),
    Any,
    Date,
    DateTime,
    /// Reader only. Leave the original row untouched until a newer node can use it.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The kind of the primary key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RecordKeyKindRow {
    Hash,
    HashRange,
    /// Reader only. Leave the original row untouched until a newer node can use it.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The primary key of a schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordKeyRow {
    pub kind: RecordKeyKindRow,
    pub allow_absent: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "FieldTypeRow"))]
    pub range_type: Option<FieldTypeRow>,
}

/// The declared keys of a schema: the primary key alone. The key of a marked field is
/// computed from `field_keys` when the schema is read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RecordKeysRow {
    pub primary: RecordKeyRow,
}

/// One schema definition, stored under `schemas/<schema name>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SchemaRow {
    pub name: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub descriptive_name: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub purpose_statement: Option<String>,
    pub schema_type: SchemaTypeRow,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "RecordKeysRow"))]
    pub record_keys: Option<RecordKeysRow>,
    pub file_required: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub fields: Option<Vec<String>>,
    pub field_classifications: BTreeMap<String, Vec<String>>,
    pub field_descriptions: BTreeMap<String, String>,
    pub field_interest_categories: BTreeMap<String, String>,
    pub field_types: BTreeMap<String, FieldTypeRow>,
    pub field_keys: BTreeMap<String, FieldKeyRow>,
    pub field_hashes: BTreeMap<String, String>,
    pub field_versions: BTreeMap<String, u32>,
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
    /// Members this build does not know, kept through every rewrite of the row.
    #[serde(flatten)]
    pub extra: UnknownMembers,
}
