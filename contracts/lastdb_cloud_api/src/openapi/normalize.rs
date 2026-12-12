//! Normalize schemars output through the shared [`openapi_emit`] normalizer, with stable
//! registry list schema aliases.

use openapi_emit::{normalize_schemas, NormalizeOptions};
use schemars::JsonSchema;
use serde_json::{Map, Value};

use crate::registry;

/// Normalize all component schemas and rename generic registry list aliases.
pub(super) fn schemas(raw: Map<String, Value>) -> Map<String, Value> {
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
    let rename: Vec<(&str, &str)> = aliases
        .iter()
        .map(|(source, target)| (source.as_str(), *target))
        .collect();
    normalize_schemas(raw, &NormalizeOptions::cloud(&rename))
}
