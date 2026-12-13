//! The JSON Schema of [`UsageEvent`], built from the one allowlist.
//!
//! Every value the server accepts is in the schema as a closed list: the event names of
//! [`EVENTS`], the envelope lists [`CHANNELS`], [`OS_NAMES`] and [`ARCHES`], and for each
//! event the property keys it may carry with their values. One `oneOf` branch per event ties
//! an event name to its own properties. Nothing here restates a list.

use schemars::{json_schema, JsonSchema, Schema, SchemaGenerator};
use serde_json::{json, Map, Value};

use crate::{
    EventSpec, UsageEvent, Values, ARCHES, CHANNELS, EVENTS, MAX_BODY_BYTES, MAX_VERSION_BYTES,
    OS_MAJOR_LIMIT, OS_NAMES,
};

/// A lowercase hyphenated UUID of version 4 with the RFC 4122 variant ([`crate::is_uuid_v4`]).
const UUID_V4_PATTERN: &str =
    "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$";
/// A version string (`is_version`): an ASCII letter or digit, then letters, digits, `.`, `-`, `+`.
const VERSION_PATTERN: &str = "^[A-Za-z0-9][A-Za-z0-9.+-]*$";

fn words(list: &[&str]) -> Value {
    json!({ "type": "string", "enum": list })
}

fn props_of(spec: &EventSpec) -> Value {
    let mut properties = Map::new();
    for prop in spec.props {
        let value = match prop.values {
            Values::Bool => json!({ "type": "boolean" }),
            Values::Enum(list) => words(list),
        };
        properties.insert(prop.key.to_owned(), value);
    }
    // The server reads `props: null` as no properties, as before.
    json!({
        "type": ["object", "null"],
        "additionalProperties": false,
        "properties": properties,
    })
}

fn branch(spec: &EventSpec) -> Value {
    // A branch names only the two members it ties together; the envelope members are
    // checked by the outer object, so the branch leaves them open.
    json!({
        "additionalProperties": true,
        "properties": {
            "event": { "const": spec.name },
            "props": props_of(spec),
        }
    })
}

impl JsonSchema for UsageEvent {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "UsageEvent".into()
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        let names: Vec<&str> = EVENTS.iter().map(|spec| spec.name).collect();
        let branches: Vec<Value> = EVENTS.iter().map(branch).collect();
        json_schema!({
            "description": "The request body of `POST /v1/usage`: one event in its envelope. Every value comes from the usage event allowlist: the event name, the channel, os and arch, and for each event the property keys it may carry and their values. `props` is absent or null when the event has no properties.",
            "type": "object",
            "additionalProperties": false,
            "x-lastdb-max-body-bytes": MAX_BODY_BYTES,
            "required": ["install_id", "event", "ts_ms", "version", "channel", "os", "os_major", "arch"],
            "properties": {
                "install_id": { "type": "string", "pattern": UUID_V4_PATTERN },
                "event": words(&names),
                "ts_ms": { "type": "integer", "minimum": 0 },
                "version": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": MAX_VERSION_BYTES,
                    "pattern": VERSION_PATTERN
                },
                "channel": words(CHANNELS),
                "os": words(OS_NAMES),
                "os_major": { "type": "integer", "minimum": 0, "maximum": OS_MAJOR_LIMIT - 1 },
                "arch": words(ARCHES),
                "props": { "type": ["object", "null"] }
            },
            "oneOf": branches
        })
    }
}
