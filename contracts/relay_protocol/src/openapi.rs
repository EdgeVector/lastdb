//! The OpenAPI document of the protocol, built from the types (feature `schema`). It is what
//! `contracts/snapshots/lastdb-cloud-relay.openapi.json` holds; nothing else writes that file.

use schemars::JsonSchema;
use serde_json::{json, Map, Value};

use crate::{
    answer_headers, headers, revision, BlobDrop, BlobGet, BlobList, BlobPut, DatabaseReset,
    Endpoint, ErrorAnswer, LogAppend, LogChanged, LogRead, LogStreams, LogTrim, PROTOCOL,
};

/// Every request and answer type, so one schema run collects them all as named definitions.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct Contract {
    log_append: (crate::LogAppendRequest, crate::LogAppendAnswer),
    log_read: (crate::LogReadRequest, crate::LogReadAnswer),
    log_streams: (crate::LogStreamsRequest, crate::LogStreamsAnswer),
    log_trim: (crate::LogTrimRequest, crate::LogTrimAnswer),
    blob_put: (crate::BlobPutRequest, crate::BlobPutAnswer),
    blob_get: (crate::BlobGetRequest, crate::BlobGetAnswer),
    blob_list: (crate::BlobListRequest, crate::BlobListAnswer),
    blob_drop: (crate::BlobDropRequest, crate::BlobDropAnswer),
    database_reset: (crate::DatabaseResetRequest, crate::DatabaseResetAnswer),
    log_changed: (crate::LogChangedRequest, crate::LogChangedAnswer),
    snapshot_manifest: crate::SnapshotManifest,
    error: ErrorAnswer,
}

/// The whole document.
///
/// # Panics
///
/// Never in practice: the schemas are plain JSON values.
#[must_use]
pub fn document() -> Value {
    let root = serde_json::to_value(schemars::schema_for!(Contract))
        .expect("a JSON Schema is a JSON value");
    let mut schemas = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for schema in schemas.values_mut() {
        rewrite_refs(schema);
        if let Some(object) = schema.as_object_mut() {
            object.remove("$schema");
        }
    }
    let mut paths = Map::new();
    for (path, item) in [
        operation::<LogAppend>(
            "logAppend",
            "Store signed entries, or one log segment, on the caller's stream.",
        ),
        operation::<LogRead>("logRead", "Read one writer's entries."),
        operation::<LogStreams>("logStreams", "List stream heads by writer and device."),
        operation::<LogTrim>(
            "logTrim",
            "Drop what a snapshot entry covers (publisher only).",
        ),
        operation::<BlobPut>("blobPut", "Begin or commit the upload of one blob."),
        operation::<BlobGet>("blobGet", "Get a presigned download of one blob."),
        operation::<BlobList>("blobList", "List the committed blobs of a database."),
        operation::<BlobDrop>("blobDrop", "Drop named blobs (publisher only)."),
        operation::<DatabaseReset>(
            "databaseReset",
            "Erase a personal database with no tombstone (publisher only).",
        ),
        operation::<LogChanged>(
            "logChanged",
            "One version for each of up to 64 databases the caller reads.",
        ),
    ] {
        paths.insert(path, item);
    }
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB relay protocol",
            "version": revision(),
            "description": "Generated from the relay_protocol crate by `cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`. Do not edit: change the types under `contracts/relay_protocol` or `contracts/mutation_log`. Behavior: docs/designs/relay-protocol.md."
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

fn operation<E: Endpoint>(id: &str, summary: &str) -> (String, Value)
where
    E::Request: JsonSchema,
    E::Answer: JsonSchema,
{
    let revision_pattern = format!("^{PROTOCOL}\\.[0-9]+$");
    let announced = json!({
        (answer_headers::REVISION): {
            "description": "The contract revision the relay serves, `<protocol>.<revision>` (info.version names the revision of this document). A relay from before revision 1 does not send it.",
            "required": true,
            "schema": { "type": "string", "pattern": revision_pattern }
        }
    });
    let mut responses = Map::new();
    responses.insert(
        "200".to_owned(),
        json!({
            "description": "OK",
            "headers": announced,
            "content": { "application/json": { "schema": reference::<E::Answer>() } }
        }),
    );
    for status in E::ROUTE.error_statuses() {
        responses.insert(
            status.to_string(),
            json!({
                "description": "Refused",
                "headers": announced,
                "content": { "application/json": { "schema": reference::<ErrorAnswer>() } }
            }),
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
        E::ROUTE.path().to_owned(),
        json!({
            "post": {
                "operationId": id,
                "summary": summary,
                "parameters": parameters,
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": reference::<E::Request>() } }
                },
                "responses": responses,
            }
        }),
    )
}

fn reference<T: JsonSchema>() -> Value {
    json!({ "$ref": format!("#/components/schemas/{}", T::schema_name()) })
}

fn rewrite_refs(value: &mut Value) {
    match value {
        Value::Object(object) => {
            for (key, inner) in object.iter_mut() {
                if key == "$ref" {
                    if let Value::String(target) = inner {
                        for prefix in ["#/$defs/", "#/definitions/"] {
                            if let Some(name) = target.strip_prefix(prefix) {
                                *target = format!("#/components/schemas/{name}");
                                break;
                            }
                        }
                    }
                } else {
                    rewrite_refs(inner);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                rewrite_refs(item);
            }
        }
        _ => {}
    }
}
