//! Normalize schemars output through the shared [`openapi_emit`] normalizer, state that every
//! object a type does not close is open, and attach LastDB-specific `x-lastdb-status-codes` on
//! the Error schema.

use std::collections::BTreeMap;

use openapi_emit::{normalize_schema as shared_normalize, normalize_schemas, NormalizeOptions};
use serde_json::{Map, Value};

use lastdb_api::ErrorCode;

/// Normalize all component schemas and attach LastDB-specific vendor metadata (`x-lastdb-status-codes`).
pub(super) fn schemas(raw: Map<String, Value>) -> Map<String, Value> {
    let mut out = normalize_schemas(raw, &NormalizeOptions::lastdb_api());
    if let Some(schema) = out.get_mut("AppAudience") {
        flatten_string_enum(schema);
    }
    for schema in out.values_mut() {
        state_open(schema);
        state_int64(schema);
    }
    if let Some(Value::Object(error)) = out.get_mut("Error") {
        error.insert("x-lastdb-status-codes".to_owned(), error_status_codes());
    }
    out
}

// A reader-only catch-all produces a oneOf with one string enum. Keep
// the writer vocabulary in its original form, including every variant.
fn flatten_string_enum(value: &mut Value) {
    let Some(schema) = value.as_object_mut() else {
        return;
    };
    let Some(Value::Array(branches)) = schema.get("oneOf") else {
        return;
    };
    let [Value::Object(fields)] = branches.as_slice() else {
        return;
    };
    if fields.len() == 2
        && fields.contains_key("enum")
        && fields.get("type").and_then(Value::as_str) == Some("string")
    {
        let fields = fields.clone();
        schema.remove("oneOf");
        schema.extend(fields);
    }
}

/// Write `additionalProperties: true` on every object with properties that does not say:
/// a type without `deny_unknown_fields` reads unknown members and ignores them (a reply, a
/// stored or a shared type). A request-only type stays `additionalProperties: false`.
fn state_open(value: &mut Value) {
    let Value::Object(obj) = value else {
        return;
    };
    if obj.contains_key("properties") && !obj.contains_key("additionalProperties") {
        obj.insert("additionalProperties".to_owned(), Value::Bool(true));
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                state_open(child);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            state_open(child);
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(Value::Array(branches)) = obj.get_mut(key) {
            for branch in branches {
                state_open(branch);
            }
        }
    }
}

/// Normalize one schema in place (query-parameter schemas).
pub(super) fn schema(value: &mut Value) {
    shared_normalize(value, &NormalizeOptions::lastdb_api());
    state_open(value);
    state_int64(value);
}

/// The largest integer every client reads exactly: 2^53 - 1, the largest safe integer of a
/// JavaScript number.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Write `format: int64` on every integer, and `maximum` 2^53 - 1 where no smaller maximum is
/// stated: a node never sends a larger integer, so a JavaScript client reads every one exactly.
fn state_int64(value: &mut Value) {
    match value {
        Value::Object(obj) => {
            let integer = match obj.get("type") {
                Some(Value::String(kind)) => kind == "integer",
                Some(Value::Array(kinds)) => kinds.iter().any(|kind| kind == "integer"),
                _ => false,
            };
            if integer {
                obj.insert("format".to_owned(), Value::String("int64".to_owned()));
                let max = obj.get("maximum").and_then(Value::as_u64);
                if max.is_none_or(|max| max > MAX_SAFE_INTEGER) {
                    obj.insert("maximum".to_owned(), Value::from(MAX_SAFE_INTEGER));
                }
            }
            for child in obj.values_mut() {
                state_int64(child);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(state_int64),
        _ => {}
    }
}

pub(super) fn error_codes() -> impl Iterator<Item = ErrorCode> {
    ErrorCode::ALL
        .iter()
        .map(|wire| ErrorCode::from_wire(wire).expect("declared error code"))
}

/// Machine-readable refusal status for each wire code, shared by both socket clients.
pub(super) fn error_http_status() -> Value {
    let mut statuses = Map::new();
    for code in error_codes() {
        statuses.insert(code.as_str().to_owned(), Value::from(code.http_status()));
    }
    Value::Object(statuses)
}

/// The codes of each HTTP status, read from [`ErrorCode::http_status`], with what each code means.
fn error_status_codes() -> Value {
    let mut by_status: BTreeMap<u16, Vec<&str>> = BTreeMap::new();
    for code in error_codes() {
        by_status
            .entry(code.http_status())
            .or_default()
            .push(code.as_str());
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
        400 => "invalid_request: also a known path with another method, and an HTTP version other than 1.0 and 1.1. unknown_fields: a request or mutation names a field, an action or another name its type does not have, on both sockets. read_resource_limit: a read over its resource limit. key_filling: a read through an alternate key that is still being filled, after the node's 10 second wait (Retry-After on a whole-request refusal; an item of a /app/v6/read list carries the code only). invalid_share_configuration: the share configuration is refused.",
        402 => "payment_required: the cloud account must pay before this call.",
        403 => "not_record_creator: a submit member's change to a record another node created, refused by this node before it is sent.",
        404 => "not_found, also for an unknown route. schema_absent: a schema name that no schema on this node has.",
        409 => "no_cloud_account: a share call with no cloud account. expected_state_mismatch: a proposal whose expected record state this node's replica does not have. cas_conflict: a write condition did not hold. version_mismatch: the app declares another app API version than this node serves. needs_upgrade: a write to a database that holds a change this LastDB does not understand; the device refuses writes to it until LastDB is upgraded.",
        413 => "too_large: a request body or request headers over the limit. field_value_too_large: a record over the record cap.",
        500 => "message is replaced with \"internal error\".",
        503 => "upgrading: a write refused while a prepare-stop hold is set. creation_pending: a write or schema declaration on a joined database before its birth arrived. share_configuration_unconfirmed: the share configuration or a signed grant is not confirmed yet. busy: also a full worker queue, on both sockets. Each carries Retry-After.",
        _ => "",
    }
}
