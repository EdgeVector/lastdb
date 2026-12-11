//! The parts of a schema definition: field types, schema types, record keys, field order
//! and alternate-key marks. [`crate::schema_def`] builds the declared and stored definitions
//! from them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::tags::{ConstFalse, EmptyObject};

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
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "ConstFalse"))]
    pub allow_absent: Option<ConstFalse>,
    /// Required for hash_range, refused for hash.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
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
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaAlternateKeyMark"))]
    pub alternate_key: Option<SchemaAlternateKeyMark>,
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldOrder"))]
    pub sorted: Option<SchemaFieldOrder>,
}
