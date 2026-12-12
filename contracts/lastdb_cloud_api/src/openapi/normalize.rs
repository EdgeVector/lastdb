//! Normalize schemars output into OpenAPI component schemas with stable aliases.

use schemars::JsonSchema;
use serde_json::{Map, Value};

use crate::registry;

/// Normalize all component schemas and rename generic registry list aliases.
pub(super) fn schemas(mut raw: Map<String, Value>) -> Map<String, Value> {
    let aliases = [
        (
            registry::InterfaceListEntry::schema_name().into_owned(),
            "InterfaceListEntry",
        ),
        (
            registry::VersionedInterfaceListEntry::schema_name().into_owned(),
            "VersionedInterfaceListEntry",
        ),
        (
            registry::InterfaceListDoc::schema_name().into_owned(),
            "InterfaceListDoc",
        ),
        (
            registry::VersionedInterfaceListDoc::schema_name().into_owned(),
            "VersionedInterfaceListDoc",
        ),
    ];
    for (source, target) in &aliases {
        if let Some(schema) = raw.remove(source) {
            raw.insert((*target).to_owned(), schema);
        }
    }
    for schema in raw.values_mut() {
        normalize(schema, &aliases);
    }
    raw
}

fn normalize(value: &mut Value, aliases: &[(String, &str)]) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    obj.remove("format");
    obj.remove("default");
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                let name = aliases
                    .iter()
                    .find(|(source, _)| source == name)
                    .map_or(name, |(_, alias)| *alias);
                *target = format!("#/components/schemas/{name}");
                break;
            }
        }
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                normalize(child, aliases);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            normalize(child, aliases);
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(items)) = obj.get_mut(key) {
            for child in items {
                normalize(child, aliases);
            }
        }
    }
}
