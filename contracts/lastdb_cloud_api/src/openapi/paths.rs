//! Build OpenAPI `paths` from [`crate::route::ROUTES`]. Only prose lives here; every method,
//! path, auth, body and schema name comes from the route table.

use openapi_emit::{insert_operation, schema_ref};
use serde_json::{json, Map, Value};

use crate::auth::{
    IDEMPOTENCY_KEEP_SECS, IDEMPOTENCY_KEY_FIELD, IDEMPOTENCY_KEY_HEADER, REGISTER_LABEL,
    REGISTER_NONCE_KEEP_SECS, REGISTER_SKEW_SECS,
};
use crate::error::{CloudErrorCode, DATE_HEADER, RETRY_AFTER_HEADER};
use crate::mailbox::{
    CROSS_ACCOUNT_FIELD, DELIVER_RETENTION_SECS, MAILBOX_RETENTION_SECS, MAX_DELIVER_UPLOAD_BYTES,
    MAX_MAILBOX_UPLOAD_BYTES, MAX_VOUCHER_LIFETIME_MS, PRESIGN_TTL_SECONDS, QUOTA_BYTES_FIELD,
    SIZE_EXCEEDED_FIELD,
};
use crate::route::{Auth, Body, ResponseBody, RouteInfo, ROUTES};

fn response_content(body: ResponseBody) -> Option<Value> {
    match body {
        ResponseBody::Json(name) => Some(json!({
            "application/json": { "schema": schema_ref(name) }
        })),
        ResponseBody::Error => Some(json!({
            "application/json": { "schema": schema_ref("CloudApiError") }
        })),
        ResponseBody::Binary => Some(json!({
            "application/octet-stream": { "schema": { "type": "string", "format": "binary" } }
        })),
        ResponseBody::Empty => None,
    }
}

fn response_headers(
    route: &RouteInfo,
    response: &crate::route::RouteResponse,
) -> Map<String, Value> {
    let mut headers = Map::new();
    if response.body == ResponseBody::Error && matches!(response.status, "429" | "503") {
        headers.insert(
            RETRY_AFTER_HEADER.to_owned(),
            json!({
                "description": "The wait before a retry, in whole seconds: retry_after_ms rounded up.",
                "schema": { "type": "integer", "format": "int64", "minimum": 0 }
            }),
        );
    }
    if route.operation_id == "cliRegister" && response.status == "400" {
        headers.insert(
            DATE_HEADER.to_owned(),
            json!({
                "description": "The service clock (RFC 9110 HTTP-date), so a client with field timestamp can see its clock offset.",
                "schema": { "type": "string" }
            }),
        );
    }
    headers
}

fn response_object(route: &RouteInfo, response: &crate::route::RouteResponse) -> Value {
    let mut obj = Map::new();
    obj.insert("description".to_owned(), json!(response.description));
    let headers = response_headers(route, response);
    if !headers.is_empty() {
        obj.insert("headers".to_owned(), Value::Object(headers));
    }
    if let Some(content) = response_content(response.body) {
        obj.insert("content".to_owned(), content);
    }
    Value::Object(obj)
}

fn idempotency_parameter() -> Value {
    json!({
        "name": IDEMPOTENCY_KEY_HEADER,
        "in": "header",
        "required": false,
        "description": format!("1 to 64 characters of A-Z a-z 0-9 _ -, chosen at random for one operation and sent unchanged with each retry of it. For {IDEMPOTENCY_KEEP_SECS} seconds a completed operation returns its original success on retry with the same key and body. Retry 503 with the same key and bytes. A different body or an unresolved prior outcome returns 409 conflict, field {IDEMPOTENCY_KEY_FIELD}. Reconcile the account before starting another operation. Never automatically retry a conflict with a new key."),
        "schema": { "type": "string", "pattern": "^[A-Za-z0-9_-]{1,64}$" }
    })
}

fn path_param(param: &crate::route::PathParam) -> Value {
    let mut schema = Map::new();
    schema.insert("type".to_owned(), json!("string"));
    if let Some(pattern) = param.pattern {
        schema.insert("pattern".to_owned(), json!(pattern));
    }
    json!({
        "name": param.name,
        "in": "path",
        "required": true,
        "description": param.description,
        "schema": Value::Object(schema)
    })
}

fn description(route: &RouteInfo) -> Option<String> {
    let exists = CloudErrorCode::AlreadyExists;
    let limited = CloudErrorCode::RateLimited;
    let quota = CloudErrorCode::QuotaExceeded;
    let forbidden = CloudErrorCode::Forbidden;
    let invalid = CloudErrorCode::InvalidRequest;
    let conflict = CloudErrorCode::Conflict;
    let unavailable = CloudErrorCode::Unavailable;
    match route.operation_id {
        "cliRegister" => Some(format!(
            "The node signs, with its Ed25519 key, `{REGISTER_LABEL}` ‖ 0x00 ‖ the JSON (RFC 8785) of `device_id`, `environment`, `nonce`, `public_key` and `timestamp`, in that order (`lastdb_cloud_api::auth::register_message`). `environment` must be the environment of this service. `timestamp` must be within {REGISTER_SKEW_SECS} seconds of the service clock; outside it the refusal is 400 `{invalid}` with field `timestamp` and the service clock in the `Date` header. Each `nonce` (16 random bytes, 32 lowercase hex) is accepted once: LastDB Cloud remembers it for {REGISTER_NONCE_KEEP_SECS} seconds, and a nonce seen again is 409 `{conflict}` with field `nonce`. A registration replaces the earlier API key of the same device."
        )),
        "developerKeysRevoke" => Some(
            "No body. The prefix is the one the key list and the create reply name. A device key cannot be revoked here.".to_owned(),
        ),
        "mailboxUpload" => Some(format!(
            "An authenticated account that is currently paid receives one presigned HTTPS PUT for the object key of `kind` and `address`. The URL is valid for {PRESIGN_TTL_SECONDS} seconds and is bound to `size` and `sha256`. Mailbox objects are at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, use key `m/<address>`, are kept {MAILBOX_RETENTION_SECS} seconds, and are write-once: any upload to an `m/<address>` that already exists is refused atomically with code `{exists}`, and presigned `m/` PUTs enforce `If-None-Match: *`. A deliver object is at most {MAX_DELIVER_UPLOAD_BYTES} bytes, uses key `d/<address>`, is kept {DELIVER_RETENTION_SECS} seconds after its latest upload, and while live is bound to its creating account: same-account uploads overwrite the object and restart its retention, while a cross-account overwrite is refused with code `{forbidden}` and field `{CROSS_ACCOUNT_FIELD}`. A spent storage quota is refused with 403 `{quota}` and field `{QUOTA_BYTES_FIELD}`, never retried; a service older than that code sends 429 `{limited}` with the same field and `retryable` false, which a client reads the same way. A `size` over the cap is refused with code `{invalid}` and field `{SIZE_EXCEEDED_FIELD}`. A store write that loses a race is 503 `{unavailable}`, retryable. Public reads use GET /m/{{address}} and GET /d/{{address}} against the environment's `mailbox_origin` (`lastdb_node/environments.json` and runtime DEV config)."
        )),
        "mailboxVoucher" => Some(format!(
            "An authenticated account that is currently paid registers the hash of a 32-byte voucher bound exclusively to one invite request address (`m/<address>`). LastDB Cloud stores the hash and bound address, not the raw voucher. The end is at most {MAX_VOUCHER_LIFETIME_MS} milliseconds after the request. Single use: the matching invite upload burns the hash for that bound `m/<address>` only."
        )),
        "mailboxInviteUpload" => Some(format!(
            "No account. The caller presents the raw voucher and request address. LastDB Cloud hashes the voucher, verifies that the stored hash is unused, unexpired, and bound to `address`, atomically burns it and reserves write-once `m/<address>`, and returns one presigned PUT for `m/<address>` with `If-None-Match: *`, at most {MAX_MAILBOX_UPLOAD_BYTES} bytes, bound to `size` and `sha256`, valid for {PRESIGN_TTL_SECONDS} seconds. A later upload with the same voucher is rejected, and an existing object at `m/<address>` is refused with code `{exists}`."
        )),
        "mailboxPublicRead" => Some(
            "https://{mailbox_host}/m/{address} (environments.json: mailbox_origin). Missing and empty are both 404. No account and no listing.".to_owned(),
        ),
        "deliverPublicRead" => Some(
            "https://{mailbox_host}/d/{address} (environments.json: mailbox_origin). Missing and empty are both 404. No account and no listing.".to_owned(),
        ),
        _ => None,
    }
}

fn operation(route: &RouteInfo) -> Value {
    let mut op = Map::new();
    op.insert("operationId".to_owned(), json!(route.operation_id));
    op.insert("summary".to_owned(), json!(route.summary));
    if let Some(text) = description(route) {
        op.insert("description".to_owned(), json!(text));
    }
    if route.contract_only {
        op.insert("x-lastdb-cloud-status".to_owned(), json!("contract-only"));
    }
    if route.mailbox_origin {
        op.insert(
            "servers".to_owned(),
            json!([{
                "url": "https://{mailbox_host}",
                "description": "Public mailbox object origin (environments.json: mailbox_origin). Reads need no account. Listing is not a route.",
                "variables": { "mailbox_host": { "default": "mailbox.lastdb-cloud.example" } }
            }]),
        );
    }
    match route.auth {
        Auth::Bearer => {
            op.insert("security".to_owned(), json!([{ "bearerAuth": [] }]));
        }
        Auth::OptionalBearer => {
            op.insert("security".to_owned(), json!([{}, { "bearerAuth": [] }]));
        }
        Auth::None => {}
    }
    let mut parameters: Vec<Value> = route.path_params.iter().map(path_param).collect();
    if route.idempotent {
        parameters.push(idempotency_parameter());
    }
    if !parameters.is_empty() {
        op.insert("parameters".to_owned(), Value::Array(parameters));
    }
    if route.body == Body::Json {
        op.insert(
            "requestBody".to_owned(),
            json!({
                "required": true,
                "content": { "application/json": { "schema": schema_ref(route.request) } }
            }),
        );
    }
    let mut responses = Map::new();
    for response in route.responses {
        responses.insert(response.status.to_owned(), response_object(route, response));
    }
    op.insert("responses".to_owned(), Value::Object(responses));
    Value::Object(op)
}

/// The `paths` object of the LastDB Cloud OpenAPI document.
pub(super) fn paths() -> Map<String, Value> {
    let mut paths = Map::new();
    for route in ROUTES {
        insert_operation(
            &mut paths,
            route.path,
            route.method.as_str(),
            operation(route),
        );
    }
    paths
}
