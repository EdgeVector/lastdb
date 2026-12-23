//! Shared wire primitive types and the JSON Schema nullable helper.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Schema helper: makes an `Option<T>` field stay in `required` while allowing JSON `null`.
#[cfg(feature = "schema")]
pub(crate) struct Nullable<T>(std::marker::PhantomData<T>);

#[cfg(feature = "schema")]
impl<T: schemars::JsonSchema> schemars::JsonSchema for Nullable<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        format!("Nullable_{}", T::schema_name()).into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let inner = generator.subschema_for::<T>().to_value();
        let value = match inner {
            Value::Object(mut obj)
                if obj.get("type").and_then(Value::as_str).is_some()
                    && !obj.contains_key("$ref")
                    && obj.get("type").and_then(Value::as_str) != Some("integer") =>
            {
                let ty = obj.remove("type").unwrap_or(Value::Null);
                obj.insert("type".to_owned(), serde_json::json!([ty, "null"]));
                Value::Object(obj)
            }
            other => serde_json::json!({ "oneOf": [{ "type": "null" }, other] }),
        };
        schemars::Schema::try_from(value).expect("valid nullable schema")
    }
}

/// Serde `deserialize_with` helper for an optional nullable field (`Option<Option<T>>`):
/// an absent field stays `None` through `#[serde(default)]`, and a present field, `null`
/// included, becomes `Some`.
///
/// # Errors
/// Propagates the inner type's deserialization error.
pub(crate) fn present<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// 1 to 64 bytes: ASCII letters, digits, hyphen, and underscore. Omit the field to use the default database. An unknown identifier is not_found and its message is "database is not registered on this node". Every database can be read where this node's key may read. /app/v6/write does what the grants of the database let this node's key do: applied (200) for a key that may write directly, pending (202) for one that may propose, permission_denied for one that may do neither. /app/v6/x/changes serves every database of the node.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DatabaseName(pub String);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for DatabaseName {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DatabaseName".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::DatabaseName").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": crate::limits::MAX_DATABASE_SELECTOR_BYTES,
            "pattern": crate::limits::DATABASE_SELECTOR_PATTERN,
            "description": "1 to 64 bytes: ASCII letters, digits, hyphen, and underscore. Omit the field to use the default database. An unknown identifier is not_found and its message is \"database is not registered on this node\". Every database can be read where this node's key may read. /app/v6/write does what the grants of the database let this node's key do: applied (200) for a key that may write directly, pending (202) for one that may propose, permission_denied for one that may do neither. /app/v6/x/changes serves every database of the node."
        })
    }
}

/// Schema name. On the app socket the name must be exact. On the owner socket a loose form can resolve. An empty name is refused on changes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaName(pub String);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SchemaName {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SchemaName".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::SchemaName").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "description": "Schema name. On the app socket the name must be exact. On the owner socket a loose form can resolve. An empty name is refused on changes."
        })
    }
}

/// 1 to 64 bytes: ASCII letters, digits, hyphen, and underscore. Omit the field, or send JSON null, to use the personal database. A bad value is invalid_request and its message is invalid database identifier. An unknown identifier is not_found and its message is database is not registered on this node. list, create, and accept do not take this field.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DatabaseSelector(pub String);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for DatabaseSelector {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DatabaseSelector".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::DatabaseSelector").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": crate::limits::MAX_DATABASE_SELECTOR_BYTES,
            "pattern": crate::limits::DATABASE_SELECTOR_PATTERN,
            "description": "1 to 64 bytes: ASCII letters, digits, hyphen, and underscore. Omit the field, or send JSON null, to use the personal database. A bad value is invalid_request and its message is invalid database identifier. An unknown identifier is not_found and its message is database is not registered on this node. list, create, and accept do not take this field."
        })
    }
}

/// Primary or alternate key on a request. hash is required and must not be empty. range is present exactly when the schema's key has a range; the node checks that against the schema.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct KeyInput {
    #[cfg_attr(feature = "schema", schemars(extend("minLength" = 1)))]
    pub hash: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub range: Option<String>,
}

/// Key on a reply. Both fields are present. Each is a string or null. A key-list hash is a string, possibly empty. A key-list range is null when the record has no range.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct Key {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub hash: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub range: Option<String>,
}

/// App-chosen mailbox JSON. LastDB carries it without reading it (`AnyJson` in OpenAPI).
pub type AnyJson = Value;

/// Field names and JSON values defined by the schema. This file cannot list them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FieldValues(pub Map<String, Value>);

#[cfg(feature = "schema")]
impl schemars::JsonSchema for FieldValues {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "FieldValues".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::FieldValues").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "additionalProperties": true,
            "description": "Field names and JSON values defined by the schema. This file cannot list them."
        })
    }
}

/// One typed value of an order_by part of a marked field: text, an integer, or a boolean. A `date` or a `date_time` is text in its usual form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum OrderValue {
    String(String),
    Integer(i64),
    Boolean(bool),
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for OrderValue {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "OrderValue".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::OrderValue").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "One typed value of an order_by part of a marked field: text, an integer, or a boolean. A `date` or a `date_time` is text in its usual form.",
            "type": ["string", "integer", "boolean"]
        })
    }
}
