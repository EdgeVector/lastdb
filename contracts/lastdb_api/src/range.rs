//! `POST /app/v6/read` range selectors.

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::types::OrderValue;

define_literal_tag!(const RangeKindAll = "all");
define_literal_tag!(const RangeKindPrefix = "prefix");
define_literal_tag!(const RangeKindBounds = "bounds");
define_literal_tag!(const RangeKindSorted = "sorted");
define_literal_tag!(const RangeKindFieldPrefix = "field_prefix");
define_literal_tag!(const RangeKindFieldFrom = "field_from");
define_literal_tag!(const RangeKindFieldUntil = "field_until");

/// Every record under one hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeAll {
    /// Always `all`.
    pub kind: RangeKindAll,
    pub hash: String,
}

/// Ranges under one hash that start with prefix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangePrefix {
    /// Always `prefix`.
    pub kind: RangeKindPrefix,
    pub hash: String,
    pub prefix: String,
}

/// Ranges under one hash from start up to end. start is included and end is not: the one
/// convention of every range form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeBounds {
    /// Always `bounds`.
    pub kind: RangeKindBounds,
    pub hash: String,
    pub start: String,
    pub end: String,
}

/// Every record, in the order of a field marked as sorted. A sorted field takes no hash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeSorted {
    /// Always `sorted`.
    pub kind: RangeKindSorted,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for RangeSorted {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "RangeSorted".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::RangeSorted").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "additionalProperties": false,
            "description": "Every record, in the order of a field marked as sorted. A sorted field takes no hash.",
            "properties": { "kind": { "const": "sorted", "description": "Always `sorted`." } },
            "required": ["kind"]
        })
    }
}

/// A read through a field marked as an alternate key or as sorted: the records whose first order_by parts equal these typed values, one value for each part from the left. hash is the marked field's value as text; a sorted field takes no hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeFieldPrefix {
    /// Always `field_prefix`.
    pub kind: RangeKindFieldPrefix,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub prefix: Vec<OrderValue>,
}

/// A read through a field marked as an alternate key or as sorted, from start up to end. Each is a list of typed values, one for each order_by part from the left. start is included and end is not, both in the key's own order: after a largest_first part, start is the larger value. Without end the read runs to the last record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeFieldFrom {
    /// Always `field_from`.
    pub kind: RangeKindFieldFrom,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub start: Vec<OrderValue>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<OrderValue>"))]
    pub end: Option<Vec<OrderValue>>,
}

/// A read through a field marked as an alternate key or as sorted, from the first record up to end, which is not included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct RangeFieldUntil {
    /// Always `field_until`.
    pub kind: RangeKindFieldUntil,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub end: Vec<OrderValue>,
}

/// One of the range forms, named by its required `kind`. all, prefix and bounds take text and serve the primary key; all also reads every record under one value of a field marked as an alternate key. sorted, field_prefix, field_from and field_until serve a field marked as an alternate key or as sorted, and take lists of typed values. Any other kind or member is refused: the request is HTTP 400 invalid_request. JSON null for prefix, start, or end is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum Range {
    All(RangeAll),
    Prefix(RangePrefix),
    Bounds(RangeBounds),
    Sorted(RangeSorted),
    FieldPrefix(RangeFieldPrefix),
    FieldFrom(RangeFieldFrom),
    FieldUntil(RangeFieldUntil),
}

impl<'de> Deserialize<'de> for Range {
    /// The `kind` names the form; the form is then parsed as a closed object.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(d)?;
        let parsed = match crate::kind_of(&value) {
            Some("all") => RangeAll::deserialize(value).map(Self::All),
            Some("prefix") => RangePrefix::deserialize(value).map(Self::Prefix),
            Some("bounds") => RangeBounds::deserialize(value).map(Self::Bounds),
            Some("sorted") => RangeSorted::deserialize(value).map(Self::Sorted),
            Some("field_prefix") => RangeFieldPrefix::deserialize(value).map(Self::FieldPrefix),
            Some("field_from") => RangeFieldFrom::deserialize(value).map(Self::FieldFrom),
            Some("field_until") => RangeFieldUntil::deserialize(value).map(Self::FieldUntil),
            Some(other) => return Err(D::Error::custom(format!("unknown range kind `{other}`"))),
            None => return Err(D::Error::custom("a range needs a kind: all, prefix, bounds, sorted, field_prefix, field_from or field_until")),
        };
        parsed.map_err(D::Error::custom)
    }
}
