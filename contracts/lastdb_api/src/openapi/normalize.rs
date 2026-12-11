//! Normalize `schemars 1.x` output into the strict JSON Schema subset enforced by
//! `scripts/ci/sdk_model.py` (the generated SDKs) and `scripts/operations/app_api_schema.py`.

use serde_json::{json, Map, Value};

/// A union whose branches may overlap sets this key to keep `anyOf`; every other `anyOf`
/// becomes `oneOf`. The key itself is removed.
const KEEP_ANY_OF: &str = "x-lastdb-keep-any-of";

/// Normalize all component schemas and attach LastDB-specific vendor metadata (`x-lastdb-status-codes`).
pub(super) fn schemas(mut raw: Map<String, Value>) -> Map<String, Value> {
    for value in raw.values_mut() {
        schema(value);
    }
    if let Some(Value::Object(error)) = raw.get_mut("Error") {
        error.insert("x-lastdb-status-codes".to_owned(), error_status_codes());
    }
    raw
}

/// Normalize one schema in place.
pub(super) fn schema(value: &mut Value) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    obj.remove("format");
    obj.remove("default");
    let keep_any_of = obj.remove(KEEP_ANY_OF).is_some();
    if !keep_any_of {
        if let Some(branches) = obj.remove("anyOf") {
            obj.insert("oneOf".to_owned(), branches);
        }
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
        for prop in props.values_mut() {
            schema(prop);
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(inner) = obj.get_mut(key) {
            schema(inner);
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(Value::Array(branches)) = obj.get_mut(key) {
            for branch in branches {
                schema(branch);
            }
        }
    }
}

fn error_status_codes() -> Value {
    json!({
        "400": "invalid_request. Status 422 is returned as 400. unknown_fields: a mutation names fields the schema does not have. read_resource_limit: a read over its resource limit. A read through an alternate key that is still being filled, after the node's 10 second wait, is key_filling (Retry-After says 1 second on a whole-request refusal; an item of a /v1/read list carries the code only).",
        "403": "permission_denied. Status 401 is returned as 403. A submit member's change to a record another node created, refused by this node before it is sent, is not_record_creator.",
        "404": "not_found, also for an unknown route. A schema name that no schema on this node has is schema_absent.",
        "409": "conflict. no_cloud_account: a share call with no cloud account. expected_state_mismatch: a proposal whose expected record state this node's replica does not have. cas_conflict: a write condition did not hold. version_mismatch: the app declares another app API version than this node serves. invalid_share_configuration: the share configuration is refused.",
        "413": "too_large. field_value_too_large: a record over the record cap.",
        "500": "internal. message is replaced with \"internal error\".",
        "503": "busy. Status 423 and 429 are returned as 503. upgrading: a write refused while a prepare-stop hold is set. birth_pending: a write or schema declaration on a joined database before its birth arrived. schema_blocked, write_resource_limit, compaction_behind, share_configuration_unconfirmed, uds_worker_queue_full (owner socket). Each carries Retry-After when retrying can help.",
        "507": "storage_full. The status stays 507."
    })
}
