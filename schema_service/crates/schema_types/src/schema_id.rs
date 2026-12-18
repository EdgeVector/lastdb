//! The schema id: one SHA-256 over an explicit identity document.
//!
//! The document is built here, by hand, from the facts that make a schema the
//! same schema: its name, its primary key, each field's name and type, and
//! whether records carry a file. Nothing else enters it, and it is never the
//! serde form of a Rust type, so adding, renaming or dropping a struct member
//! cannot move an id. The display name, purpose, field descriptions,
//! classifications and field marks are the schema's description: they are
//! stored and compared beside the id.
//!
//! `id = sha256(SCHEMA_ID_DOMAIN || JCS(document))`, 64 lowercase hex. A change
//! to this recipe is a new domain tag and a new `IDENTITY_HASH_ALGO_VERSION`.
//! `contracts/snapshots/schema-ids.json` pins the ids of real definitions.

use crate::record_keys::{RecordKeyKind, RecordKeys};
use crate::{DeclarativeSchemaDefinition, FieldValueType};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// The identity document of a schema with explicit record keys.
#[must_use]
pub fn identity_document(schema: &DeclarativeSchemaDefinition, keys: &RecordKeys) -> Value {
    let fields: BTreeMap<&str, Value> = schema
        .fields
        .iter()
        .flatten()
        .map(|name| (name.as_str(), type_document(schema.get_field_type(name))))
        .collect();
    let mut key = Map::new();
    let kind = match keys.primary.kind {
        RecordKeyKind::Hash => "hash",
        RecordKeyKind::HashRange => "hash_range",
    };
    key.insert("kind".into(), Value::from(kind));
    if let Some(range) = &keys.primary.range_type {
        key.insert("range_type".into(), type_document(range));
    }
    json!({
        "v": 2,
        "name": schema.name.trim(),
        "key": key,
        "fields": fields,
        "file_required": schema.file_required,
    })
}

/// The id of an identity document.
#[must_use]
pub fn schema_id(document: &Value) -> String {
    let bytes = json_canon::to_vec(document).expect("an identity document canonicalizes");
    let mut hash = Sha256::new();
    hash.update(disk_format::crypto::SCHEMA_ID_DOMAIN);
    hash.update(bytes);
    format!("{:x}", hash.finalize())
}

/// A field type in the closed contract form: a bare name, or a one-key object.
fn type_document(field_type: &FieldValueType) -> Value {
    let one = |tag: &str, inner: Value| json!({ tag: inner });
    match field_type {
        FieldValueType::String => "String".into(),
        FieldValueType::Integer => "Integer".into(),
        FieldValueType::Float => "Float".into(),
        FieldValueType::Number => "Number".into(),
        FieldValueType::Boolean => "Boolean".into(),
        FieldValueType::Null => "Null".into(),
        FieldValueType::Any => "Any".into(),
        FieldValueType::Date => "Date".into(),
        FieldValueType::DateTime => "DateTime".into(),
        FieldValueType::Array(inner) => one("Array", type_document(inner)),
        FieldValueType::Map(inner) => one("Map", type_document(inner)),
        FieldValueType::Object(members) => one(
            "Object",
            Value::Object(
                members
                    .iter()
                    .map(|(name, inner)| (name.clone(), type_document(inner)))
                    .collect(),
            ),
        ),
        FieldValueType::OneOf(variants) => one(
            "OneOf",
            Value::Array(variants.iter().map(type_document).collect()),
        ),
    }
}
