//! The LastDB access a listed app declares.

use serde_json::{json, Value};

pub use lastdb_cloud_api::registry::{InterfaceAccess as Access, InterfaceSchemaSet as SchemaSet};

/// The app API extensions this build can grant to a listed app.
pub use lastdb_api::version::EXTENSIONS as KNOWN_EXTENSIONS;

/// The launcher extensions this build can grant to a listed app.
pub use lastdb_api::version::LAUNCHER_EXTENSIONS;

/// The access value that means every schema, in place of a name list or a map.
///
/// Allowed on `read` and `write` at every app API version.
pub const ALL_SCHEMAS: &str = "*";

const MAX_ENTRIES: usize = 256;

fn schema_set_entries_ok(set: &SchemaSet) -> bool {
    match set {
        SchemaSet::All(marker) => marker == ALL_SCHEMAS,
        SchemaSet::Named(map) => {
            map.len() <= MAX_ENTRIES
                && map
                    .iter()
                    .all(|(name, id)| schema_name(name) && definition_id(id))
        }
    }
}

/// Registration value: `"*"` or the schema names, without definition ids.
#[must_use]
pub fn registration_value(set: &SchemaSet) -> Value {
    match set {
        SchemaSet::Named(map) => json!(map.keys().collect::<Vec<_>>()),
        SchemaSet::All(marker) => json!(marker),
    }
}

/// True when every schema name, definition ID and extension name is well formed.
/// A string other than [`ALL_SCHEMAS`] is not well formed.
#[must_use]
pub fn access_well_formed(access: &Access) -> bool {
    schema_set_entries_ok(&access.read)
        && schema_set_entries_ok(&access.write)
        && access.extensions.len() <= MAX_ENTRIES
        && access.extensions.iter().all(|name| extension_name(name))
}

/// The declared extensions this build cannot grant.
#[must_use]
pub fn unknown_extensions(access: &Access) -> Vec<&str> {
    access
        .extensions
        .iter()
        .map(String::as_str)
        .filter(|name| !KNOWN_EXTENSIONS.contains(name) && !LAUNCHER_EXTENSIONS.contains(name))
        .collect()
}

fn schema_name(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b'-'))
}

fn definition_id(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn extension_name(value: &str) -> bool {
    (1..=40).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}
