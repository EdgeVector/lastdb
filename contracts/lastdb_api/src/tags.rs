//! Wire enum tags and boolean, null and empty-object literal markers. The string-constant
//! tag macro is in `literal_tag`.

use serde::{Deserialize, Serialize};

/// Database member role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum Role {
    Read,
    Submit,
    Write,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Role {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Role".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["read", "submit", "write"],
            "x-lastdb-open": true
        })
    }
}

/// Public (`any`) grant role: always `"read"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum AnyRole {
    Read,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for AnyRole {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AnyRole".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["read"],
            "x-lastdb-open": true
        })
    }
}

/// Outcome of the last relay upload attempt for a received database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum PublishOutcome {
    Confirmed,
    Refused,
    Unconfirmed,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for PublishOutcome {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PublishOutcome".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["confirmed", "refused", "unconfirmed"],
            "x-lastdb-open": true
        })
    }
}

/// The status of a [`crate::DatabasesPublishAttempt`], named by its `kind`: `http` with the
/// HTTP `status` the relay answered, or `failure` with the `reason` the turn stopped before an
/// answer. A reader keeps a kind it does not know as `Unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum PublishStatus {
    Http {
        status: u16,
    },
    Failure {
        reason: PublishFailure,
    },
    /// A kind this build does not know: a newer node sent it. Never sent.
    #[serde(other, skip_serializing)]
    Unknown,
}

/// Why a relay append stopped when no HTTP status names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum PublishFailure {
    /// The node has no usable cloud credentials.
    NoCredentials,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
}

#[cfg(feature = "schema")]
pub(crate) struct NullablePublishStatus;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for NullablePublishStatus {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "NullablePublishStatus".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "oneOf": [
                { "type": "null" },
                {
                    "type": "object",
                    "additionalProperties": true,
                    "properties": {
                        "kind": { "const": "http" },
                        "status": { "type": "integer", "minimum": 0, "maximum": 65535 }
                    },
                    "required": ["kind", "status"]
                },
                {
                    "type": "object",
                    "additionalProperties": true,
                    "properties": {
                        "kind": { "const": "failure" },
                        "reason": { "type": "string", "enum": ["no_credentials"], "x-lastdb-open": true }
                    },
                    "required": ["kind", "reason"]
                }
            ]
        })
    }
}

/// How `declare_schema` resolved the declared schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum DeclareResolution {
    Register,
    Reuse,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for DeclareResolution {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DeclareResolution".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["register", "reuse"],
            "x-lastdb-open": true
        })
    }
}

/// Boolean marker matching only `true` (emits `{"type": "boolean", "enum": [true]}`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OnlyTrue;

impl Serialize for OnlyTrue {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(true)
    }
}

impl<'de> Deserialize<'de> for OnlyTrue {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom("expected true"))
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for OnlyTrue {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "OnlyTrue".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "boolean", "enum": [true] })
    }
}

/// Boolean marker matching only `false` (emits `{"type": "boolean", "enum": [false]}`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OnlyFalse;

impl Serialize for OnlyFalse {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(false)
    }
}

impl<'de> Deserialize<'de> for OnlyFalse {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Err(serde::de::Error::custom("expected false"))
        } else {
            Ok(Self)
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for OnlyFalse {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "OnlyFalse".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "boolean", "enum": [false] })
    }
}

/// Boolean constant `true` (emits `{"const": true}`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConstTrue;

impl Serialize for ConstTrue {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(true)
    }
}

impl<'de> Deserialize<'de> for ConstTrue {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom("expected true"))
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ConstTrue {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ConstTrue".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "const": true })
    }
}

/// Boolean constant `false` (emits `{"type": "boolean", "const": false}`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConstFalse;

impl Serialize for ConstFalse {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(false)
    }
}

impl<'de> Deserialize<'de> for ConstFalse {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Err(serde::de::Error::custom("expected false"))
        } else {
            Ok(Self)
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ConstFalse {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ConstFalse".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "boolean", "const": false })
    }
}

/// The empty JSON object `{}` and nothing else.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmptyObject;

impl Serialize for EmptyObject {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        s.serialize_map(Some(0))?.end()
    }
}

impl<'de> Deserialize<'de> for EmptyObject {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let map = serde_json::Map::<String, serde_json::Value>::deserialize(d)?;
        if map.is_empty() {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom("expected an empty object"))
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for EmptyObject {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "EmptyObject".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "object", "maxProperties": 0, "additionalProperties": false })
    }
}
