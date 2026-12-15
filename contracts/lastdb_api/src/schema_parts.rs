//! The parts of a schema definition: field types, schema types, record keys, field order
//! and alternate-key marks. [`crate::schema_def`] builds the declared and stored definitions
//! from them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::tags::ConstFalse;

/// A field type. A bare name, or a one-key object for Array, Map, Object and OneOf. A reader
/// takes a name, or a one-key object, that it does not know as [`Self::Unknown`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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
    /// A type this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

impl SchemaFieldValueType {
    /// True when this type, or a type inside it, is [`Self::Unknown`].
    #[must_use]
    pub fn has_unknown(&self) -> bool {
        match self {
            Self::Unknown => true,
            Self::Array(inner) | Self::Map(inner) => inner.has_unknown(),
            Self::Object(fields) => fields.values().any(Self::has_unknown),
            Self::OneOf(variants) => variants.iter().any(Self::has_unknown),
            _ => false,
        }
    }
}

impl<'de> Deserialize<'de> for SchemaFieldValueType {
    /// A bare name or a one-key object, as serde writes an externally tagged enum. A name or a
    /// key this build does not know is [`Self::Unknown`].
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(d)?;
        fn inner<T: serde::de::DeserializeOwned, E: serde::de::Error>(
            value: serde_json::Value,
        ) -> Result<T, E> {
            serde_json::from_value(value).map_err(E::custom)
        }
        match value {
            serde_json::Value::String(name) => Ok(match name.as_str() {
                "String" => Self::String,
                "Integer" => Self::Integer,
                "Float" => Self::Float,
                "Number" => Self::Number,
                "Boolean" => Self::Boolean,
                "Null" => Self::Null,
                "Any" => Self::Any,
                "Date" => Self::Date,
                "DateTime" => Self::DateTime,
                _ => Self::Unknown,
            }),
            serde_json::Value::Object(map) if map.len() == 1 => {
                let Some((name, value)) = map.into_iter().next() else {
                    return Err(D::Error::custom("a field type object has one key"));
                };
                Ok(match name.as_str() {
                    "Array" => Self::Array(Box::new(inner::<_, D::Error>(value)?)),
                    "Map" => Self::Map(Box::new(inner::<_, D::Error>(value)?)),
                    "Object" => Self::Object(inner::<_, D::Error>(value)?),
                    "OneOf" => Self::OneOf(inner::<_, D::Error>(value)?),
                    _ => Self::Unknown,
                })
            }
            _ => Err(D::Error::custom(
                "a field type is a name or an object with one key",
            )),
        }
    }
}

/// Stored schema layout. A declaration accepts only Hash and HashRange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum SchemaType {
    Single,
    Hash,
    Range,
    HashRange,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The layout a declaration may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DeclaredSchemaType {
    Hash,
    HashRange,
}

/// The kind of a primary key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum SchemaRecordKeyKind {
    Hash,
    HashRange,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// The primary key of a schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaRecordKeyDefinition {
    pub kind: SchemaRecordKeyKind,
    /// Omitted when false. A primary key cannot allow an absent address.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ConstFalse"))]
    pub allow_absent: Option<ConstFalse>,
    /// Required for hash_range, refused for hash.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldValueType"))]
    pub range_type: Option<SchemaFieldValueType>,
}

/// Explicit record keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaRecordKeys {
    pub primary: SchemaRecordKeyDefinition,
}

/// The order of a sorted field, or of one order_by part.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum SchemaFieldOrder {
    #[default]
    Ascending,
    /// The largest value first. For a time that is the newest first.
    LargestFirst,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// One order_by part with its order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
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
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum SchemaOrderPart {
    Field(String),
    Ordered(SchemaOrderedField),
}

/// The fields that order the records under one value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaOrderBy {
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = 8)))]
    pub order_by: Vec<SchemaOrderPart>,
}

/// true finds records by the field's value; an order_by object also orders them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum SchemaAlternateKeyMark {
    Flag(bool),
    Ordered(SchemaOrderBy),
}

/// The mark of one field. A field is an alternate key or sorted, not both. At most 16 marked fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct SchemaFieldKey {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaAlternateKeyMark"))]
    pub alternate_key: Option<SchemaAlternateKeyMark>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "SchemaFieldOrder"))]
    pub sorted: Option<SchemaFieldOrder>,
}
