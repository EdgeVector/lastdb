//! The `access` block of the app manifest and of the signed listing.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// List of schema or extension names (at most `MANIFEST_ACCESS_ENTRIES`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ManifestNameList(pub Vec<String>);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ManifestNameList {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ManifestNameList".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::ManifestNameList").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "array",
            "maxItems": crate::limits::MANIFEST_ACCESS_ENTRIES,
            "items": {
                "type": "string",
                "minLength": 1,
                "maxLength": crate::limits::MAX_SCHEMA_NAME_BYTES,
                "pattern": crate::limits::MANIFEST_NAME_PATTERN
            }
        })
    }
}

/// Every schema on the node. It names none of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct AllSchemas;

impl Serialize for AllSchemas {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str("*")
    }
}

impl<'de> Deserialize<'de> for AllSchemas {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == "*" {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom("expected \"*\""))
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for AllSchemas {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AllSchemas".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::AllSchemas").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["*"],
            "description": "Every schema on the node. It names none of them."
        })
    }
}

/// Schema names the app asks for, or * for every schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ManifestSchemaSide {
    All(AllSchemas),
    Names(ManifestNameList),
}

/// The access block a developer writes in the app manifest: read, write, and extensions. Any other key is refused. read and write are each a list of schema names or the string *. A schema name is 1 to 128 characters of ASCII letters, digits, underscore, dot, slash, or hyphen. An extension name is 1 to 40 characters of lowercase ASCII letters, digits, or underscore. A name that breaks those rules fails publish with one generic message. The schema entry itself is not defined here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ManifestAccess {
    /// Schemas the app reads. * means every schema and names none.
    pub read: ManifestSchemaSide,
    /// Schemas the app writes. * means every schema and names none. It does not grant read.
    pub write: ManifestSchemaSide,
    /// Extension names the app calls. Install grants only names this node advertises in GET /api/v2/version. * is not a value here.
    pub extensions: ManifestNameList,
}

/// Schema name to the definition id of the one version the app was built against. At most 256 entries. A name is 1 to 128 characters of ASCII letters, digits, underscore, dot, slash, or hyphen. A definition id is 64 lowercase hex characters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DefinitionMap(pub BTreeMap<String, String>);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for DefinitionMap {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DefinitionMap".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::DefinitionMap").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "additionalProperties": { "type": "string" },
            "description": "Schema name to the definition id of the one version the app was built against. At most 256 entries. A name is 1 to 128 characters of ASCII letters, digits, underscore, dot, slash, or hyphen. A definition id is 64 lowercase hex characters."
        })
    }
}

/// Schema name to definition id, or * for every schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ListingSchemaSide {
    All(AllSchemas),
    Definitions(DefinitionMap),
}

/// The access block on the signed listing. Publish replaces each schema name with that name and its definition id. The string * stays * and means every schema. Unknown keys are rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ListingAccess {
    /// Schemas the app reads, or * for every schema.
    pub read: ListingSchemaSide,
    /// Schemas the app writes, or * for every schema.
    pub write: ListingSchemaSide,
    /// Extension names. An extension name is 1 to 40 characters of lowercase ASCII letters, digits, or underscore. Install grants only names this node advertises in GET /api/v2/version.
    #[cfg_attr(feature = "schema", schemars(extend("maxItems" = 256)))]
    pub extensions: Vec<String>,
}
