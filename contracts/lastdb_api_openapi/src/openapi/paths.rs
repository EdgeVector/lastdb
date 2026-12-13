//! Build OpenAPI `paths` from [`lastdb_api::route::ROUTES`], plus the shared security scheme and
//! error response. Only prose lives here; every method, path, header, body and schema name
//! comes from the route table.

use openapi_emit::{insert_operation, schema_ref};
use serde_json::{json, Map, Value};

use lastdb_api::limits::headers::{
    IDEMPOTENCY_KEY, RETRY_AFTER, X_LASTDB_APP, X_LASTDB_CLIENT, X_LASTDB_CONSUMER_PID,
    X_LASTDB_LAUNCHER_DIR, X_LASTDB_REGISTER_ONLY,
};
use lastdb_api::limits::{
    APP_ID_PATTERN, DATABASE_SELECTOR_PATTERN, MAX_CREATE_IDEMPOTENCY_KEY_BYTES,
    MAX_DATABASE_SELECTOR_BYTES, PROCESS_ID_PATTERN, UUID_PATTERN, VISIBLE_ASCII_PATTERN,
};
use lastdb_api::route::{Body, Method, RouteHeader, RouteInfo, Surface, ROUTES};

/// Error statuses an app route answers with. Every one carries an `ErrorEnvelope`.
const APP_ERROR_STATUSES: &[&str] = &["400", "403", "404", "409", "413", "500", "503", "507"];

pub(super) fn security_schemes() -> Value {
    json!({
        "app": {
            "type": "apiKey",
            "in": "header",
            "name": X_LASTDB_APP,
            "description": "Required on the app socket. The value is the app id. An app id the node has no grant for is permission_denied. The owner socket does not require this header. The root security list allows either socket."
        }
    })
}

/// The one error response of every route.
pub(super) fn responses() -> Value {
    json!({
        "Error": {
            "description": "Every refusal, at every status (404 included). A known path with another method, and an HTTP version other than 1.0 and 1.1, are 400 invalid_request. Request headers that are too large are 413 too_large. Status 422 is returned as 400, 401 as 403, and 423 and 429 as 503. Status 500 replaces message with \"internal error\".",
            "headers": {
                (RETRY_AFTER): {
                    "description": "Seconds to wait before retrying a retryable refusal (503, or 400 key_filling on a whole-request refusal).",
                    "required": false,
                    "schema": { "type": "integer", "minimum": 0 }
                }
            },
            "content": {
                "application/json": {
                    "schema": { "$ref": "#/components/schemas/ErrorEnvelope" }
                }
            }
        }
    })
}

/// Longer prose for an operation than the one-line route summary.
fn summary(route: &RouteInfo) -> &'static str {
    match route.operation_id {
        "write" => "Apply conditional mutations, or propose one. The call is the same for every database: the node does what the grants of the database let its key do. A key that may write directly commits the list, all or nothing (200, applied). A key that may only propose signs a proposal of one mutation (202, pending), and a node that may decide it publishes it or does not. A key that may do neither is refused (403). An Idempotency-Key header, a lowercase hyphenated UUID, names the proposal; without it the node makes the id.",
        "databases" => "Read schema metadata under schema read grants; database administration requires the databases extension. One closed request object per action; x-lastdb-action-replies names the reply type of each action.",
        "mailbox" => "App-scoped signatures, sealed opaque objects and mailbox transport. Requires the mailbox extension. No invitation or database semantics. x-lastdb-action-replies names the reply type of each action.",
        _ => route.summary,
    }
}

fn response_description(operation_id: &str, status: &str) -> &'static str {
    match (operation_id, status) {
        ("read", _) => "One result per read, in order. An item error is inside this body, not an HTTP error.",
        ("write", "200") => "The list is on disk. revisions follows request order.",
        ("write", _) => "The node may only propose changes to this database. It signed the one mutation as a proposal and wrote no record. The write_status action of /app/x/databases says what became of it. Before it signs, the node runs the record rule of the database on the proposal from its own store, and a change that a node that decides would not accept is refused at once and not sent: a replace or delete, by a key with the submit role, of a record another node created is 403 not_record_creator, and a change whose expected state the record does not have (a create of a record that exists, a revision the record is not at) is 409 expected_state_mismatch. Neither is retried as it is. A proposal that passes can still end not_accepted. A proposal carries one mutation and no file; a list or a file is 400.",
        ("appBind", _) => "The bound socket path and scoped app data directory.",
        ("appVersion", _) => "The app API version, the node key, the build, and the closed lists of capabilities and extensions. It does not carry api_version.",
        ("changes", _) => "A page of change entries, or a head with no entries.",
        ("databases", _) => "The action's success JSON. Without the databases extension, schemas and identity aggregates contain only schemas allowed by the app's read grant.",
        ("mailbox", _) => "The action result. Node private keys never leave the daemon.",
        _ => "Success.",
    }
}

fn header_description(operation_id: &str, header: &str) -> &'static str {
    match (operation_id, header) {
        ("write", IDEMPOTENCY_KEY) => "Optional non-nil UUID naming a submitted proposal so retries return the same proposal.",
        ("databases", IDEMPOTENCY_KEY) => "Optional retry key: create derives a deterministic database id and birth; grant durably binds exact parameters and returns the original acknowledgement on retry.",
        (_, IDEMPOTENCY_KEY) => "Optional retry key (not with database_id).",
        (_, X_LASTDB_CONSUMER_PID) => "Optional process ID above 1 of the process consuming the bound socket so the daemon retains the binding while that process or process group remains alive.",
        ("appsDeclareSchema" | "databaseAppsDeclareSchema", X_LASTDB_APP) => "Optional calling app attribution. When present and different from app_id, cross-namespace retention and field_keys limits apply.",
        (_, X_LASTDB_APP) => "The app id. Required on the app socket; a bound capability socket and the owner socket do not need it.",
        (_, X_LASTDB_CLIENT) => "Optional client label reported by GET /api/ops.",
        (_, X_LASTDB_LAUNCHER_DIR) => "Optional launcher directory name to register for the app. Requires the app_bind extension.",
        (_, X_LASTDB_REGISTER_ONLY) => "Optional. 1 registers the launcher directory without binding a socket.",
        _ => "",
    }
}

/// The format of a request header, as JSON Schema keywords from the limits of the contract.
fn header_schema(operation_id: &str, header: &str) -> Value {
    match (operation_id, header) {
        ("write", IDEMPOTENCY_KEY) => json!({ "type": "string", "pattern": UUID_PATTERN }),
        (_, IDEMPOTENCY_KEY) => json!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_CREATE_IDEMPOTENCY_KEY_BYTES,
            "pattern": VISIBLE_ASCII_PATTERN
        }),
        (_, X_LASTDB_APP) => json!({ "type": "string", "pattern": APP_ID_PATTERN }),
        (_, X_LASTDB_CONSUMER_PID) => json!({ "type": "string", "pattern": PROCESS_ID_PATTERN }),
        (_, X_LASTDB_REGISTER_ONLY) => json!({ "type": "string", "enum": ["1"] }),
        _ => json!({ "type": "string" }),
    }
}

fn header_param(operation_id: &str, header: &RouteHeader) -> Value {
    json!({
        "name": header.name,
        "in": "header",
        "required": header.required,
        "description": header_description(operation_id, header.name),
        "schema": header_schema(operation_id, header.name),
        "x-lastdb-header-source": header.source.as_str()
    })
}

fn path_params(path: &str) -> Vec<Value> {
    let mut params = Vec::new();
    if path.contains("{database}") {
        params.push(json!({
            "name": "database",
            "in": "path",
            "required": true,
            "description": "Database selector: a 64-hex database ID or an alias.",
            "schema": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_DATABASE_SELECTOR_BYTES,
                "pattern": DATABASE_SELECTOR_PATTERN
            }
        }));
    }
    if path.contains("{name}") {
        params.push(json!({
            "name": "name",
            "in": "path",
            "required": true,
            "description": "URL-encoded schema name (single path segment, no slash).",
            "schema": { "type": "string", "minLength": 1, "pattern": "^[^/]+$" }
        }));
    }
    params
}

fn query_params(route: &RouteInfo) -> Vec<Value> {
    let Some(schema) = lastdb_api::route::query_schema(route.operation_id) else {
        return Vec::new();
    };
    let schema = schema.to_value();
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    props
        .iter()
        .map(|(name, prop)| {
            let mut prop = prop.clone();
            let description = prop
                .as_object_mut()
                .and_then(|obj| obj.remove("description"))
                .unwrap_or(Value::Null);
            super::normalize::schema(&mut prop);
            json!({
                "name": name,
                "in": "query",
                "required": false,
                "description": description,
                "schema": prop
            })
        })
        .collect()
}

/// `x-lastdb-action-requests` and `x-lastdb-action-replies` of an action route: the request
/// and the reply schema of each action.
fn action_tables(operation_id: &str) -> Option<(Value, Value)> {
    let table = match operation_id {
        "databases" => lastdb_api::DATABASES_ACTION_REPLIES,
        "mailbox" => lastdb_api::MAILBOX_ACTION_REPLIES,
        _ => return None,
    };
    let requests: Map<String, Value> = table
        .iter()
        .map(|(action, request, _)| ((*action).to_owned(), schema_ref(request)))
        .collect();
    let replies: Map<String, Value> = table
        .iter()
        .map(|(action, _, reply)| ((*action).to_owned(), schema_ref(reply)))
        .collect();
    Some((Value::Object(requests), Value::Object(replies)))
}

fn operation(route: &RouteInfo) -> Value {
    let mut params: Vec<Value> = route
        .headers
        .iter()
        .map(|header| header_param(route.operation_id, header))
        .collect();
    params.extend(path_params(route.path));
    params.extend(query_params(route));

    let mut responses = Map::new();
    for response in route.responses {
        responses.insert(
            response.status.to_owned(),
            json!({
                "description": response_description(route.operation_id, response.status),
                "content": { "application/json": { "schema": schema_ref(response.schema) } }
            }),
        );
    }
    let error = json!({ "$ref": "#/components/responses/Error" });
    match route.surface {
        Surface::App => {
            for status in APP_ERROR_STATUSES {
                responses.insert((*status).to_owned(), error.clone());
            }
        }
        Surface::Owner => {
            responses.insert("default".to_owned(), error);
        }
    }

    let mut op = Map::new();
    op.insert("operationId".to_owned(), json!(route.operation_id));
    op.insert("summary".to_owned(), json!(summary(route)));
    if route.surface == Surface::App {
        op.insert("security".to_owned(), json!([{}, { "app": [] }]));
    }
    op.insert("parameters".to_owned(), Value::Array(params));
    let body_required = match route.body {
        Body::Json => Some(true),
        Body::OptionalJson => Some(false),
        Body::Query | Body::None => None,
    };
    if let Some(required) = body_required {
        op.insert(
            "requestBody".to_owned(),
            json!({
                "required": required,
                "content": { "application/json": { "schema": schema_ref(route.request) } }
            }),
        );
    }
    op.insert("responses".to_owned(), Value::Object(responses));
    // The Rust types of the route: the request type (also of a query) and the reply type,
    // which for a route with several success statuses is the union of their bodies.
    if !route.request.is_empty() {
        op.insert("x-lastdb-request".to_owned(), json!(route.request));
    }
    op.insert("x-lastdb-reply".to_owned(), json!(route.reply));
    if let Some(batch) = route.batch {
        op.insert(
            "x-lastdb-batch-limit".to_owned(),
            json!({
                "field": batch.field,
                "reply_field": batch.reply_field,
                "limit": batch.limit,
                "constant": batch.constant,
                "sum_field": batch.sum_field
            }),
        );
    }
    if route.item_retry {
        op.insert("x-lastdb-item-retry".to_owned(), json!(true));
    }
    if let Some((requests, replies)) = action_tables(route.operation_id) {
        op.insert("x-lastdb-action-requests".to_owned(), requests);
        op.insert("x-lastdb-action-replies".to_owned(), replies);
    }
    Value::Object(op)
}

/// The `paths` object of one surface.
pub(super) fn paths(surface: Surface) -> Map<String, Value> {
    let mut paths = Map::new();
    for route in ROUTES.iter().filter(|route| route.surface == surface) {
        let method = match route.method {
            Method::Get => "get",
            Method::Post => "post",
        };
        insert_operation(&mut paths, route.path, method, operation(route));
    }
    paths
}
