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
    account_databases: (
        crate::AccountDatabasesRequest,
        crate::AccountDatabasesAnswer,
    ),
    log_streams: (crate::LogStreamsRequest, crate::LogStreamsAnswer),
    log_trim: (crate::LogTrimRequest, crate::LogTrimAnswer),
    blob_put: (crate::BlobPutRequest, crate::BlobPutAnswer),
    blob_get: (crate::BlobGetRequest, crate::BlobGetAnswer),
    blob_list: (crate::BlobListRequest, crate::BlobListAnswer),
    blob_drop: (crate::BlobDropRequest, crate::BlobDropAnswer),
    database_named: (crate::NamedMemberRequest, crate::NamedMemberAnswer),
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
    open_read_item(&mut schemas);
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
            "description": "Generated from the relay_protocol crate by `cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`. Do not edit: change the types under `contracts/relay_protocol` or `contracts/mutation_log`. Behavior: docs/designs/relay-protocol.md. Every request object is closed: a relay refuses an unknown field. Every answer object is open: a client ignores a field it does not know, and skips a `log.read` item of a `kind` it does not know. The request signature covers the host the request is sent to (`relay_protocol::signed_message`). A signed entry is one string: the exact bytes of its frame in base64url without padding."
        },
        "x-relay-limits": {
            "list_page": crate::LIST_PAGE,
            "max_batch": crate::MAX_BATCH,
            "max_drop_digests": crate::MAX_DROP_DIGESTS,
            "max_changed_databases": crate::MAX_CHANGED_DATABASES,
            "max_drop_heads": crate::MAX_DROP_HEADS,
            "max_member_future_skew_ms": crate::MAX_MEMBER_FUTURE_SKEW_MS,
            "max_segment_bytes": crate::MAX_SEGMENT_BYTES,
            "max_segment_frame_bytes": crate::MAX_SEGMENT_FRAME_BYTES,
            "max_answer_bytes": crate::MAX_ANSWER_BYTES,
            "platform_payload_max_bytes": crate::PLATFORM_PAYLOAD_MAX_BYTES,
        },
        "paths": paths,
        "components": { "schemas": schemas },
    })
}

/// Serde's last variant accepts every other tag. Schemars emits the literal "unknown"
/// instead. Exclude all known tags from the fallback so malformed entries still fail.
fn open_read_item(schemas: &mut Map<String, Value>) {
    let item = schemas
        .get_mut("ReadItem")
        .expect("log.read carries ReadItem");
    item["type"] = json!("object");
    item["x-lastdb-open"] = json!(true);
    let variants = item["oneOf"]
        .as_array_mut()
        .expect("ReadItem is a tagged union");
    for variant in &mut *variants {
        variant["additionalProperties"] = json!(true);
    }
    let (fallback, known) = variants.split_last_mut().expect("ReadItem has a catch-all");
    let tags: Vec<_> = known
        .iter()
        .map(|variant| {
            variant["properties"]["kind"]["const"]
                .as_str()
                .expect("ReadItem kind")
        })
        .collect();
    let kind = &mut fallback["properties"]["kind"];
    assert_eq!(kind["const"], "unknown");
    *kind = json!({ "type": "string", "not": { "enum": tags } });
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
        header_param(headers::SIGNER, &hex64),
        header_param(headers::DATABASE_ID, &hex64),
        header_param(
            headers::ISSUED_AT_SECS,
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
