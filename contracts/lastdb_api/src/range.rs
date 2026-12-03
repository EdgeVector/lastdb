//! Canonical `POST /v1/read` range selector DTOs.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::OrderValue;

/// Every record under one hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangeAll {
    pub hash: String,
}

/// Ranges under one hash that start with prefix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangePrefix {
    pub hash: String,
    pub prefix: String,
}

/// Ranges under one hash from start through end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangeBounds {
    pub hash: String,
    pub start: String,
    pub end: String,
}

/// Every record, in the order of a field marked as sorted. An empty object: a sorted field takes no hash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeSorted {}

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
            "description": "Every record, in the order of a field marked as sorted. An empty object: a sorted field takes no hash.",
            "properties": {}
        })
    }
}

/// A read through a field marked as an alternate key or as sorted: the records whose first order_by parts equal these typed values, one value for each part from the left. hash is the marked field's value as text; a sorted field takes no hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangeFieldPrefix {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub prefix: Vec<OrderValue>,
}

/// A read through a field marked as an alternate key or as sorted, from start up to end. Each is a list of typed values, one for each order_by part from the left. start is included and end is not, both in the key's own order: after a largest_first part, start is the larger value. Without end the read runs to the last record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangeFieldFrom {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub start: Vec<OrderValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<OrderValue>"))]
    pub end: Option<Vec<OrderValue>>,
}

/// A read through a field marked as an alternate key or as sorted, from the first record up to end, which is not included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RangeFieldUntil {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub hash: Option<String>,
    pub end: Vec<OrderValue>,
}

/// One of the range forms. The first three take text and serve the primary key; the first also reads every record under one value of a field marked as an alternate key. The others serve a field marked as an alternate key or as sorted, and take lists of typed values. Any other combination is invalid_request on that read item. JSON null for prefix, start, or end is treated as absent by the parser and is not one of these forms.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum Range {
    All(RangeAll),
    Prefix(RangePrefix),
    Bounds(RangeBounds),
    Sorted(RangeSorted),
    FieldPrefix(RangeFieldPrefix),
    FieldFrom(RangeFieldFrom),
    FieldUntil(RangeFieldUntil),
}

/// Loose server-side `/v1/read` range parser preserving invalid-combination item errors.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawRangeSelector {
    #[serde(default)]
    pub hash: Option<String>,
    #[serde(default)]
    pub prefix: Option<Value>,
    #[serde(default)]
    pub start: Option<Value>,
    #[serde(default)]
    pub end: Option<Value>,
}
