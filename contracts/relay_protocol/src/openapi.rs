//! The OpenAPI document of the protocol, built from [`crate::ROUTES`] (feature `schema`).
//! It is what `contracts/snapshots/lastdb-cloud-relay.openapi.json` holds; nothing else writes
//! that file.

use openapi_emit::{insert_operation, normalize_schemas, schema_ref, NormalizeOptions};
use schemars::JsonSchema;
use serde_json::{json, Map, Value};

use crate::{headers, ErrorAnswer, RouteInfo, PROTOCOL, ROUTES};

/// The request and answer types that carry no signed entry and no manifest.
#[derive(JsonSchema)]
#[allow(dead_code)]
pub(crate) struct Shared {
    log_streams: (crate::LogStreamsRequest, crate::LogStreamsAnswer),
    log_trim: (crate::LogTrimRequest, crate::LogTrimAnswer),
    blob_put: (crate::BlobPutRequest, crate::BlobPutAnswer),
    blob_get: (crate::BlobGetRequest, crate::BlobGetAnswer),
    blob_list: (crate::BlobListRequest, crate::BlobListAnswer),
    blob_drop: (crate::BlobDropRequest, crate::BlobDropAnswer),
    database_reset: (crate::DatabaseResetRequest, crate::DatabaseResetAnswer),
    log_changed: (crate::LogChangedRequest, crate::LogChangedAnswer),
    error: ErrorAnswer,
}

/// Every type a route sends or answers, as the schema roots of the document.
#[derive(JsonSchema)]
#[allow(dead_code)]
pub(crate) struct Contract {
    log_append: (crate::LogAppendRequest, crate::LogAppendAnswer),
    log_read: (crate::LogReadRequest, crate::LogReadAnswer),
    rest: Shared,
    snapshot_manifest: crate::SnapshotManifest,
    stored_row: crate::StoredRow,
}

/// The JSON Schema of every type of the protocol.
pub(crate) fn contract_schema() -> Value {
    serde_json::to_value(schemars::schema_for!(Contract)).unwrap_or(Value::Null)
}

/// The OpenAPI 3.1 document of the relay protocol.
#[must_use]
pub fn document() -> Value {
    let root = contract_schema();
    let raw = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut schemas = normalize_schemas(raw, &NormalizeOptions::relay());
    schemas.remove("Shared");
    let mut paths = Map::new();
    for info in ROUTES {
        let (path, item) = operation(info);
        // Each relay route is POST-only; the path item already holds the method.
        if let Value::Object(methods) = item {
            for (method, op) in methods {
                insert_operation(&mut paths, &path, &method, op);
            }
        }
    }
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB relay protocol",
            "version": PROTOCOL,
            "description": "Generated from the relay_protocol crate by `cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`. Do not edit: change the types under `contracts/relay_protocol` or `contracts/mutation_log`. Behavior: docs/designs/relay-protocol.md. Every request object and every answer object is closed: an unknown field is refused. A signed entry is one string: the exact bytes of its frame in base64url without padding."
        },
        "x-relay-limits": {
            "list_page": crate::LIST_PAGE,
            "max_batch": crate::MAX_BATCH,
            "max_drop_digests": crate::MAX_DROP_DIGESTS,
            "max_changed_databases": crate::MAX_CHANGED_DATABASES,
            "max_drop_heads": crate::MAX_DROP_HEADS,
            "max_member_future_skew_ms": crate::MAX_MEMBER_FUTURE_SKEW_MS,
        },
        "paths": paths,
        "components": { "schemas": schemas },
    })
}

fn header_param(name: &str, schema: &Value) -> Value {
    json!({ "name": name, "in": "header", "required": true, "schema": schema })
}

fn operation(info: &RouteInfo) -> (String, Value) {
    let answer = |description: &str, schema: Value| {
        json!({
            "description": description,
            "content": { "application/json": { "schema": schema } }
        })
    };
    let mut responses = Map::new();
    responses.insert(
        crate::SUCCESS_STATUS.to_string(),
        answer("OK", schema_ref(info.answer)),
    );
    for status in info.route.error_statuses() {
        responses.insert(
            status.to_string(),
            answer("Refused", schema_ref("ErrorAnswer")),
        );
    }
    let hex64 = json!({ "type": "string", "pattern": "^[0-9a-f]{64}$" });
    let parameters = vec![
        header_param(
            headers::PROTOCOL,
            &json!({ "type": "string", "const": PROTOCOL }),
        ),
        header_param(headers::NODE_KEY, &hex64),
        header_param(headers::DATABASE_ID, &hex64),
        header_param(headers::DEVICE_ID, &hex64),
        header_param(
            headers::ISSUED_AT,
            &json!({ "type": "string", "pattern": "^[0-9]+$" }),
        ),
        header_param(headers::NONCE, &hex64),
        header_param(
            headers::SIGNATURE,
            &json!({ "type": "string", "pattern": "^[A-Za-z0-9_-]{86}$" }),
        ),
    ];
    (
        info.route.path().to_owned(),
        json!({
            "post": {
                "operationId": info.operation_id,
                "summary": info.summary,
                "parameters": parameters,
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": schema_ref(info.request) } }
                },
                "responses": responses,
            }
        }),
    )
}
