//! OpenAPI path, header parameter, security scheme, and response definitions for the App API.

use serde_json::{json, Map, Value};

use crate::limits::{headers, routes};

const ERROR_STATUSES: &[&str] = &["400", "403", "404", "409", "413", "500", "503", "507"];

struct OpSpec<'a> {
    operation_id: &'a str,
    summary: &'a str,
    parameters: Vec<Value>,
    req_schema: &'a str,
    ok_description: &'a str,
    ok_schema: &'a str,
    extra_success: Option<(&'a str, &'a str, &'a str)>,
}

pub(super) fn security_schemes() -> Value {
    json!({
        "app": {
            "type": "apiKey",
            "in": "header",
            "name": headers::X_LASTDB_APP,
            "description": "Required on the app socket. The value is the app id. An app id the node has no grant for is permission_denied. The owner socket does not require this header. The root security list allows either socket."
        }
    })
}

pub(super) fn responses() -> Value {
    json!({
        "Error": {
            "description": "Whole-request refusal. Status 422 is returned as 400, 401 as 403, and 423 and 429 as 503. Status 500 replaces message with \"internal error\". Status 507 stays 507 and its code is internal.",
            "headers": {
                (headers::RETRY_AFTER): {
                    "description": "Seconds to wait before retrying a retryable refusal (503 busy/upgrading/birth_pending/first_snapshot_pending, or 400 key_filling on a whole-request refusal).",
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

pub(super) fn app_paths() -> Map<String, Value> {
    let mut paths = Map::new();
    paths.insert(routes::V1_X_MAILBOX.to_owned(), post_op(OpSpec {
        operation_id: "mailbox",
        summary: "App-scoped signatures, sealed opaque objects and mailbox transport. Requires the mailbox extension. No invitation or database semantics.",
        parameters: Vec::new(), req_schema: "MailboxRequest",
        ok_description: "The action result. Node private keys never leave the daemon.",
        ok_schema: "MailboxReply", extra_success: None,
    }));
    paths.insert(
        routes::V1_READ.to_owned(),
        post_op(OpSpec {
            operation_id: "read",
            summary: "Read records or keys. Each item returns its own result or its own error.",
            parameters: Vec::new(),
            req_schema: "ReadRequest",
            ok_description: "One result per read, in order. An item error is inside this body, not an HTTP error.",
            ok_schema: "ReadReply",
            extra_success: None,
        }),
    );
    paths.insert(
        routes::V1_WRITE.to_owned(),
        post_op(OpSpec {
            operation_id: "write",
            summary: "Apply conditional mutations, or propose one. The call is the same for every database: the node does what the grants of the database let its key do. A key that may write directly commits the list, all or nothing (200, applied). A key that may only propose signs a proposal of one mutation (202, pending), and a node that may decide it publishes it or does not. A key that may do neither is refused (403). An Idempotency-Key header, a lowercase hyphenated UUID, names the proposal; without it the node makes the id.",
            parameters: vec![idempotency_key_param(
                "Optional lowercase hyphenated UUID naming a submitted proposal so retries return the same proposal.",
            )],
            req_schema: "WriteRequest",
            ok_description: "The list is on disk. revisions follows request order.",
            ok_schema: "WriteResult",
            extra_success: Some((
                "202",
                "The node may only propose changes to this database. It signed the one mutation as a proposal and wrote no record. The write_status action of /v1/x/databases says what became of it. Before it signs, the node runs the record rule of the database on the proposal from its own store, and a change that a node that decides would not accept is refused at once and not sent: a replace or delete, by a key with the submit role, of a record another node created is 403 not_record_creator, and a change whose expected state the record does not have (a create of a record that exists, a revision the record is not at) is 409 expected_state_mismatch. Neither is retried as it is. A proposal that passes can still end not_accepted. A proposal carries one mutation and no file; a list or a file is 400.",
                "WritePending",
            )),
        }),
    );
    paths.insert(
        routes::V1_X_APP_BIND.to_owned(),
        post_op(OpSpec {
            operation_id: "app_bind",
            summary: "Bind a capability socket for an already-registered app. Requires the app_bind extension. This extension has no version.",
            parameters: vec![consumer_pid_param()],
            req_schema: "AppBindExtensionRequest",
            ok_description: "The bound socket path and scoped app data directory.",
            ok_schema: "AppBindExtensionReply",
            extra_success: None,
        }),
    );
    paths.insert(
        routes::V1_X_CHANGES.to_owned(),
        post_op(OpSpec {
            operation_id: "changes",
            summary:
                "Read the numbered list of changed record keys. This extension has no version.",
            parameters: Vec::new(),
            req_schema: "ChangesRequest",
            ok_description: "A page of change entries, or a head with no entries.",
            ok_schema: "ChangesReply",
            extra_success: None,
        }),
    );
    paths.insert(
        routes::V1_X_DATABASES.to_owned(),
        post_op(OpSpec {
            operation_id: "databases",
            summary: "Read schema metadata under schema read grants; database administration requires the databases extension. This extension has no version.",
            parameters: vec![idempotency_key_param(
                "Optional retry key (1 to 128 visible ASCII bytes): create derives a deterministic database id and birth; grant durably binds exact parameters and returns the original acknowledgement on retry.",
            )],
            req_schema: "DatabasesRequest",
            ok_description: "The action's success JSON. Without the databases extension, schemas and identity aggregates contain only schemas allowed by the app's read grant.",
            ok_schema: "DatabasesReply",
            extra_success: None,
        }),
    );
    paths
}

fn idempotency_key_param(description: &str) -> Value {
    json!({
        "name": headers::IDEMPOTENCY_KEY,
        "in": "header",
        "required": false,
        "description": description,
        "schema": { "type": "string" }
    })
}

fn consumer_pid_param() -> Value {
    json!({
        "name": headers::X_LASTDB_CONSUMER_PID,
        "in": "header",
        "required": false,
        "description": "Optional positive process ID (> 1) of the process consuming the bound socket so the daemon retains the binding while that process or process group remains alive.",
        "schema": { "type": "string" }
    })
}

fn client_header_param() -> Value {
    json!({
        "name": headers::X_LASTDB_CLIENT,
        "in": "header",
        "required": false,
        "description": "Optional client label reported by GET /api/ops.",
        "schema": { "type": "string" }
    })
}

fn post_op(spec: OpSpec<'_>) -> Value {
    let mut responses = Map::new();
    responses.insert(
        "200".to_owned(),
        json!({
            "description": spec.ok_description,
            "content": {
                "application/json": {
                    "schema": { "$ref": format!("#/components/schemas/{}", spec.ok_schema) }
                }
            }
        }),
    );
    if let Some((status, description, schema)) = spec.extra_success {
        responses.insert(
            status.to_owned(),
            json!({
                "description": description,
                "content": {
                    "application/json": {
                        "schema": { "$ref": format!("#/components/schemas/{schema}") }
                    }
                }
            }),
        );
    }
    for status in ERROR_STATUSES {
        responses.insert(
            (*status).to_owned(),
            json!({ "$ref": "#/components/responses/Error" }),
        );
    }
    let mut op = Map::new();
    op.insert(
        "operationId".to_owned(),
        Value::String(spec.operation_id.to_owned()),
    );
    op.insert("summary".to_owned(), Value::String(spec.summary.to_owned()));
    op.insert("security".to_owned(), json!([{}, { "app": [] }]));
    let mut params = vec![client_header_param()];
    params.extend(spec.parameters);
    op.insert("parameters".to_owned(), Value::Array(params));
    op.insert(
        "requestBody".to_owned(),
        json!({
            "required": true,
            "content": {
                "application/json": {
                    "schema": { "$ref": format!("#/components/schemas/{}", spec.req_schema) }
                }
            }
        }),
    );
    op.insert("responses".to_owned(), Value::Object(responses));
    json!({ "post": Value::Object(op) })
}
