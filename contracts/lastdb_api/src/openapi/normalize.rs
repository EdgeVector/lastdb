//! Normalize `schemars 1.x` output into the strict JSON Schema subset enforced by
//! `scripts/ci/sdk_model.py` (the generated SDKs) and `scripts/operations/app_api_schema.py`.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::ErrorCode;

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

/// The codes of each HTTP status, read from [`ErrorCode::http_status`], with what each code means.
fn error_status_codes() -> Value {
    let mut by_status: BTreeMap<u16, Vec<&str>> = BTreeMap::new();
    for wire in ErrorCode::ALL {
        if let Some(code) = ErrorCode::from_wire(wire) {
            by_status.entry(code.http_status()).or_default().push(wire);
        }
    }
    let statuses = by_status
        .into_iter()
        .map(|(status, codes)| {
            let text = format!("{}. {}", codes.join(", "), status_note(status));
            (
                status.to_string(),
                Value::String(text.trim_end().to_owned()),
            )
        })
        .collect();
    Value::Object(statuses)
}

fn status_note(status: u16) -> &'static str {
    match status {
        400 => "unknown_fields: a request or mutation names fields its type does not have. read_resource_limit: a read over its resource limit. key_filling: a read through an alternate key that is still being filled, after the node's 10 second wait (Retry-After on a whole-request refusal; an item of a /v1/read list carries the code only). invalid_share_configuration: the share configuration is refused.",
        402 => "payment_required: the cloud account must pay before this call.",
        403 => "not_record_creator: a submit member's change to a record another node created, refused by this node before it is sent.",
        404 => "not_found, also for an unknown route. schema_absent: a schema name that no schema on this node has.",
        409 => "no_cloud_account: a share call with no cloud account. expected_state_mismatch: a proposal whose expected record state this node's replica does not have. cas_conflict: a write condition did not hold. version_mismatch: the app declares another app API version than this node serves.",
        413 => "field_value_too_large: a record over the record cap.",
        500 => "message is replaced with \"internal error\".",
        503 => "upgrading: a write refused while a prepare-stop hold is set. birth_pending: a write or schema declaration on a joined database before its birth arrived. share_configuration_unconfirmed: the share configuration or a signed grant is not confirmed yet. uds_worker_queue_full: owner socket only. Each carries Retry-After.",
        _ => "",
    }
}
