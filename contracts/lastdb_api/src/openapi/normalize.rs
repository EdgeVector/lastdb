//! Normalize `schemars 1.x` output into the strict JSON Schema subset enforced by
//! `scripts/lints/app_api_types.py` and `scripts/operations/app_api_schema.py`.

use serde_json::{json, Map, Value};

/// Normalize all component schemas and attach LastDB-specific vendor metadata (`x-lastdb-status-codes`).
pub(super) fn schemas(mut raw: Map<String, Value>) -> Map<String, Value> {
    for schema in raw.values_mut() {
        normalize_schema(schema);
    }
    if let Some(Value::Object(error)) = raw.get_mut("Error") {
        error.insert("x-lastdb-status-codes".to_owned(), error_status_codes());
    }
    raw
}

fn normalize_schema(value: &mut Value) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    obj.remove("format");
    obj.remove("default");
    if let Some(branches) = obj.remove("anyOf") {
        obj.insert("oneOf".to_owned(), branches);
    }
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                *target = format!("#/components/schemas/{name}");
                break;
            }
        }
        // Only `$ref`, `description`, `title`, and `x-*` may sit beside `$ref`.
        obj.retain(|key, _| {
            matches!(key.as_str(), "$ref" | "description" | "title") || key.starts_with("x-")
        });
        return;
    }
    if let Some(Value::Object(props)) = obj.get_mut("properties") {
        for prop_schema in props.values_mut() {
            normalize_schema(prop_schema);
        }
    }
    if let Some(items) = obj.get_mut("items") {
        normalize_schema(items);
    }
    if let Some(additional) = obj.get_mut("additionalProperties") {
        normalize_schema(additional);
    }
    if let Some(Value::Array(branches)) = obj.get_mut("oneOf") {
        for branch in branches {
            normalize_schema(branch);
        }
    }
    if let Some(Value::Array(branches)) = obj.get_mut("allOf") {
        for branch in branches {
            normalize_schema(branch);
        }
    }
}

fn error_status_codes() -> Value {
    json!({
        "400": "invalid_request. Status 422 is returned as 400. A read through an alternate key that is still being filled, after the node's 10 second wait, is key_filling with the same status; read again (Retry-After says 1 second on a whole-request refusal; an item of a /v1/read list carries the code only).",
        "403": "permission_denied. Status 401 is returned as 403. A submit member's change to a record another node created, refused by this node before it is sent, is not_record_creator.",
        "404": "not_found. A schema name that no schema on this node has (a read, a write or a changes request naming a schema that is not loaded) is schema_absent with the same status.",
        "409": "conflict. A share call with no cloud account is no_cloud_account. A proposal whose expected record state this node's replica does not have, refused before it is sent, is expected_state_mismatch.",
        "413": "too_large",
        "500": "internal. message is replaced with \"internal error\".",
        "503": "busy. Status 423 and 429 are returned as 503. A write refused while a prepare-stop upgrade hold is set is upgrading with Retry-After. A write or schema declaration on a database this device joined by databaseId, before its birth arrived from the relay, is birth_pending with Retry-After. A grant, remove_member, or publication_status call before the first snapshot is published is first_snapshot_pending with Retry-After.",
        "507": "internal. The status stays 507 and the storage message is kept."
    })
}
