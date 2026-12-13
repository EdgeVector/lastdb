//! The OpenAPI document of the protocol, built from [`crate::ROUTES`] (feature `schema`).
//! It is what `contracts/snapshots/lastdb-cloud-relay.openapi.json` holds; nothing else writes
//! that file.

use openapi_emit::{insert_operation, normalize_schemas, schema_ref, NormalizeOptions};
use schemars::JsonSchema;
use serde_json::{json, Map, Value};

use crate::{headers, ErrorAnswer, Route, RouteInfo, PROTOCOL, ROUTES};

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

/// Every type a route sends or answers, as the schema roots of the document. Protocols 2 and 3
/// have the same types; their documents differ only as [`Flavor`] says.
#[derive(JsonSchema)]
#[allow(dead_code)]
pub(crate) struct Contract {
    log_append: (crate::LogAppendRequest, crate::LogAppendAnswer),
    log_read: (crate::LogReadRequest, crate::LogReadAnswer),
    rest: Shared,
    snapshot_manifest: crate::SnapshotManifest,
    stored_row: crate::StoredRow,
}

/// What one protocol's document differs in.
pub(crate) struct Flavor {
    /// The value of the protocol header.
    pub(crate) protocol: &'static str,
    /// `info.version`.
    pub(crate) version: String,
    /// The path of a route.
    pub(crate) path: fn(Route) -> &'static str,
    /// The answer header that names a revision, where the protocol has one.
    pub(crate) revision_header: Option<&'static str>,
    /// Whether a signed entry and the types inside it refuse unknown fields.
    pub(crate) closed_entries: bool,
    /// Whether the `blob_size` and `change_count` of a `bundle` entry carry their caps
    /// ([`crate::check_bundle_caps`]) as schema bounds. From protocol 3.
    pub(crate) bundle_caps: bool,
}

/// The types inside a signed entry that are objects of their own in the document.
const ENTRY_PARTS: [&str; 5] = [
    "DeviceHead",
    "IncorporatedFrom",
    "MutationFileRef",
    "RelayUrl",
    "SnapshotThrough",
];

/// Write into the schemas what `mutation_log::read_closed_entry` enforces: an entry of any kind
/// and every object inside it has no other field, and the `namespace` of a kind that has a
/// fixed one is that name. serde cannot say the first on a type that flattens its header and
/// body, so the derived schema does not carry it.
fn close_entries(schemas: &mut Map<String, Value>) {
    for part in ENTRY_PARTS {
        if let Some(Value::Object(schema)) = schemas.get_mut(part) {
            schema.insert("additionalProperties".to_owned(), Value::Bool(false));
        }
    }
    let kinds = schemas
        .get_mut("SignedEntry")
        .and_then(|entry| entry.get_mut("oneOf"))
        .and_then(Value::as_array_mut);
    for kind in kinds.into_iter().flatten() {
        let Value::Object(schema) = kind else {
            continue;
        };
        schema.insert("additionalProperties".to_owned(), Value::Bool(false));
        let fixed = schema
            .get("properties")
            .and_then(|properties| properties.get("kind"))
            .and_then(|kind| kind.get("const"))
            .and_then(Value::as_str)
            .and_then(mutation_log::EntryKind::from_wire)
            .and_then(mutation_log::EntryKind::fixed_namespace);
        let namespace = schema
            .get_mut("properties")
            .and_then(|properties| properties.get_mut("namespace"))
            .and_then(Value::as_object_mut);
        if let (Some(fixed), Some(namespace)) = (fixed, namespace) {
            namespace.insert("const".to_owned(), Value::from(fixed));
        }
    }
}

/// Write into the `bundle` kind of a signed entry the caps [`crate::check_bundle_caps`] enforces:
/// `blob_size` from 1 to [`crate::BUNDLE_BLOB_SIZE_MAX`] and `change_count` from 1 to
/// [`crate::BUNDLE_CHANGE_COUNT_MAX`]. The bounds are read from those constants, the one
/// definition of the caps.
fn cap_bundles(schemas: &mut Map<String, Value>) {
    let kinds = schemas
        .get_mut("SignedEntry")
        .and_then(|entry| entry.get_mut("oneOf"))
        .and_then(Value::as_array_mut);
    for kind in kinds.into_iter().flatten() {
        let is_bundle = kind
            .pointer("/properties/kind/const")
            .and_then(Value::as_str)
            == Some(mutation_log::EntryKind::Bundle.wire());
        if !is_bundle {
            continue;
        }
        for (member, maximum) in [
            ("blob_size", crate::BUNDLE_BLOB_SIZE_MAX),
            ("change_count", u64::from(crate::BUNDLE_CHANGE_COUNT_MAX)),
        ] {
            if let Some(Value::Object(schema)) = kind.pointer_mut(&format!("/properties/{member}"))
            {
                schema.insert("minimum".to_owned(), Value::from(1_u64));
                schema.insert("maximum".to_owned(), Value::from(maximum));
            }
        }
    }
}

/// The JSON Schema of every type of protocol 4.
pub(crate) fn contract_schema() -> Value {
    serde_json::to_value(schemars::schema_for!(Contract)).unwrap_or(Value::Null)
}

/// The OpenAPI 3.1 document of the relay protocol (protocol 4).
#[must_use]
pub fn document() -> Value {
    build(
        &Flavor {
            protocol: PROTOCOL,
            version: PROTOCOL.to_owned(),
            path: Route::path,
            revision_header: None,
            closed_entries: true,
            bundle_caps: true,
        },
        &contract_schema(),
    )
}

/// The document of one protocol from the JSON Schema of its types.
pub(crate) fn build(flavor: &Flavor, root: &Value) -> Value {
    let raw = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut schemas = normalize_schemas(raw, &NormalizeOptions::relay());
    schemas.remove("Shared");
    if flavor.closed_entries {
        close_entries(&mut schemas);
    }
    if flavor.bundle_caps {
        cap_bundles(&mut schemas);
    }
    let mut paths = Map::new();
    for info in ROUTES {
        let (path, item) = operation(flavor, info);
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
            "version": flavor.version,
            "description": "Generated from the relay_protocol crate by `cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`. Do not edit: change the types under `contracts/relay_protocol` or `contracts/mutation_log`. Behavior: docs/designs/relay-protocol.md. Every request object and every answer object is closed: an unknown field is refused."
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

fn operation(flavor: &Flavor, info: &RouteInfo) -> (String, Value) {
    let announced = flavor.revision_header.map(|header| {
        let revision_pattern = format!("^{}\\.[0-9]+$", flavor.protocol);
        json!({
            (header): {
                "description": "The contract revision the relay serves, `<protocol>.<revision>` (info.version names the revision of this document).",
                "required": true,
                "schema": { "type": "string", "pattern": revision_pattern }
            }
        })
    });
    let answer = |description: &str, schema: Value| {
        let mut answer = Map::new();
        answer.insert("description".to_owned(), Value::from(description));
        if let Some(announced) = &announced {
            answer.insert("headers".to_owned(), announced.clone());
        }
        answer.insert(
            "content".to_owned(),
            json!({ "application/json": { "schema": schema } }),
        );
        Value::Object(answer)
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
            &json!({ "type": "string", "const": flavor.protocol }),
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
        (flavor.path)(info.route).to_owned(),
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
