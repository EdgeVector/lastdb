//! The `databases` extension. Most actions call the owner route's handler.
//! A success reply is that handler's JSON. A refusal uses the app API error shape.
//! The signed-log grant actions are served in `databases_chain`.

use fold_db::access::AccessContext;
use serde_json::{Map, Value};

use super::bad;
use super::databases_reply::pass_owner;
use crate::exec::calling_app::active_app;
use crate::exec::database_routes;
use crate::exec::reply::HostError;
use crate::exec::with_handler_timeout_budget;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::valid_selector;
use crate::lastdb_uds::{admin_handler_timeout, handler_timeout, DATABASES_PATH};

const ACCEPT_PATH: &str = lastdb_api::limits::routes::DATABASES_ACCEPT;

struct OwnerCall {
    method: &'static str,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl OwnerCall {
    fn empty(method: &'static str, target: String) -> Self {
        Self {
            method,
            target,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn json(method: &'static str, target: String, body: &Value) -> Result<Self, HostError> {
        let bytes = serde_json::to_vec(body)
            .map_err(|_| HostError::internal("could not encode the owner body"))?;
        Ok(Self {
            method,
            target,
            headers: Vec::new(),
            body: bytes,
        })
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    fn request(self) -> UdsRequest {
        UdsRequest {
            method: self.method.to_owned(),
            target: self.target,
            headers: self.headers,
            body: self.body,
        }
    }
}

pub(in crate::exec) async fn databases_route(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match run(req, ctx, host).await {
        Ok(response) => response,
        Err(error) => super::fail(&error),
    }
}

async fn run(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> Result<UdsResponse, HostError> {
    let body = super::schema_metadata::authorize_body(&req.body)?;
    let action = required_string(&body, "action")?;
    let bound = crate::exec::calling_app::active_database();
    if bound.is_some() && matches!(action, "create" | "accept") {
        return Err(HostError::new(
            403,
            "use an unbound app socket to create or accept a database",
        ));
    }
    if action == "contact" {
        return super::databases_contact::run(&body, host);
    }
    if super::databases_chain::handles(action) {
        // The chain actions sign through the store; their futures are large, so
        // they live on the heap rather than in this route's state.
        return Box::pin(super::databases_chain::run(action, &body, ctx, host)).await;
    }
    let call = build(action, &body, req, host)?;
    // declare_schema uses the admin budget the owner route uses. The route
    // wrapper is longer, so this deadline is the one that answers, in the
    // app API error shape.
    let budget = if action == "declare_schema" {
        admin_handler_timeout()
    } else {
        handler_timeout()
    };
    let mut inner = call.request();
    let response = with_handler_timeout_budget(
        ctx,
        budget,
        database_routes::execute_database_request(&mut inner, ctx, host),
    )
    .await;
    if is_upgrading_response(&response) {
        return Err(HostError::upgrading());
    }
    let response = pass_owner(response)?;
    if action == "schemas" {
        return super::schema_metadata::restrict(response);
    }
    if let Some(bound) = bound.filter(|_| action == "list") {
        let mut body: Value = serde_json::from_slice(&response.body)
            .map_err(|_| HostError::internal("could not read the database list"))?;
        let rows = body["databases"]
            .as_array_mut()
            .ok_or_else(|| HostError::internal("the database list is incomplete"))?;
        rows.retain(|row| row["id"].as_str() == Some(bound.as_ref()));
        if let Some(row) = rows.first_mut() {
            row["default"] = Value::Bool(true);
        }
        return Ok(super::ok(&body));
    }
    Ok(response)
}

fn build(
    action: &str,
    body: &Map<String, Value>,
    req: &UdsRequest,
    host: &Host,
) -> Result<OwnerCall, HostError> {
    match action {
        "list" => list_request(body),
        "create" => create_request(body, req),
        "accept" => accept_request(body),
        "schemas" => schemas_request(body, host),
        "declare_schema" => declare_request(body, req, host),
        "share_link" => share_link_request(body, host),
        "write_status" => write_status_request(body, host),
        _ => Err(bad(format!("unknown action {action}"))),
    }
}

fn list_request(body: &Map<String, Value>) -> Result<OwnerCall, HostError> {
    allow(body, &[])?;
    Ok(OwnerCall::empty("GET", DATABASES_PATH.to_owned()))
}

fn create_request(body: &Map<String, Value>, req: &UdsRequest) -> Result<OwnerCall, HostError> {
    allow(body, &["name", "databaseId"])?;
    let mut owner = Map::new();
    copy_string(body, &mut owner, "name")?;
    copy_present(body, &mut owner, &["databaseId"]);
    let call = OwnerCall::json("POST", DATABASES_PATH.to_owned(), &Value::Object(owner))?;
    Ok(
        match req.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY) {
            Some(key) => call.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY, key),
            None => call,
        },
    )
}

fn accept_request(body: &Map<String, Value>) -> Result<OwnerCall, HostError> {
    allow(body, &["link", "name"])?;
    let mut owner = Map::new();
    copy_string(body, &mut owner, "link")?;
    copy_present(body, &mut owner, &["name"]);
    OwnerCall::json("POST", ACCEPT_PATH.to_owned(), &Value::Object(owner))
}

fn share_link_request(body: &Map<String, Value>, host: &Host) -> Result<OwnerCall, HostError> {
    allow(body, &["database"])?;
    Ok(OwnerCall::empty(
        "POST",
        scoped(&database_id(body, host)?, "share/link"),
    ))
}

fn schemas_request(body: &Map<String, Value>, host: &Host) -> Result<OwnerCall, HostError> {
    allow(
        body,
        &["database", "include_full", "include_definition_ids"],
    )?;
    let id = database_id(body, host)?;
    Ok(OwnerCall::empty("GET", schemas_target(&id, body)?))
}

fn declare_request(
    body: &Map<String, Value>,
    req: &UdsRequest,
    host: &Host,
) -> Result<OwnerCall, HostError> {
    allow(
        body,
        &["database", "schema", "intent", "retention", "app_id"],
    )?;
    let schema = required_object(body, "schema")?;
    // The databases extension is the permission. The read and write lists
    // govern /v1/read and /v1/write. A missing or empty name is the owner
    // handler's refusal, and that handler requires the namespace to match app_id.
    // Cross-namespace `field_keys` rules (preserving installed marks, additive
    // sparse keys, refusing conflicting edits with 403) are enforced canonically
    // in `schema_declare` after `expand_manifest_schema()`.
    let app_id = declared_app_id(body)?;
    let header_app = req
        .header(lastdb_api::limits::headers::X_LASTDB_APP)
        .map(str::trim)
        .filter(|id| !id.is_empty());
    let caller = active_app()
        .map(|app| app.app.clone())
        .or_else(|| header_app.map(str::to_owned));
    if let Some(caller) = caller {
        let namespace = app_id.trim();
        if namespace != caller && body.get("retention").is_some_and(|v| !v.is_null()) {
            return Err(HostError::new(
                403,
                format!("app '{caller}' may not configure retention on namespace '{namespace}'"),
            ));
        }
    }
    let id = database_id(body, host)?;
    let mut owner = Map::new();
    owner.insert("app_id".into(), Value::String(app_id));
    owner.insert("schema".into(), schema.clone());
    copy_present(body, &mut owner, &["intent", "retention"]);
    let call = OwnerCall::json(
        "POST",
        scoped(&id, "apps/declare-schema"),
        &Value::Object(owner),
    )?;
    Ok(match header_app {
        Some(app) => call.header(lastdb_api::limits::headers::X_LASTDB_APP, app),
        None => call,
    })
}

/// On the app socket a present `app_id` is the schema namespace. Omit it, or
/// send JSON null, and the calling app's id is used. The owner socket still
/// requires the field. The owner handler requires the schema namespace to match.
fn declared_app_id(body: &Map<String, Value>) -> Result<String, HostError> {
    if let Some(app) = active_app() {
        return Ok(match optional_string(body, "app_id")? {
            Some(id) => id.to_owned(),
            None => app.app.clone(),
        });
    }
    Ok(required_string(body, "app_id")?.to_owned())
}

/// The status of a write that waits, on any database.
fn write_status_request(body: &Map<String, Value>, host: &Host) -> Result<OwnerCall, HostError> {
    allow(body, &["database", "mutation_id"])?;
    let mut owner = Map::new();
    copy_string(body, &mut owner, "mutation_id")?;
    OwnerCall::json(
        "POST",
        scoped(&database_id(body, host)?, "write/status"),
        &Value::Object(owner),
    )
}

pub(super) fn object(bytes: &[u8]) -> Result<Map<String, Value>, HostError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| bad(format!("invalid databases body: {error}")))?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(bad("the body must be a JSON object")),
    }
}

pub(super) fn allow(body: &Map<String, Value>, keys: &[&str]) -> Result<(), HostError> {
    for key in body.keys() {
        if key != "action" && !keys.contains(&key.as_str()) {
            return Err(bad(format!("unknown field {key}")));
        }
    }
    Ok(())
}

pub(super) fn required_string<'a>(
    body: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a str, HostError> {
    match body.get(key) {
        Some(Value::String(text)) if !text.is_empty() => Ok(text),
        Some(Value::String(_)) | None => Err(bad(format!("{key} is required"))),
        Some(_) => Err(bad(format!("{key} must be a string"))),
    }
}

fn optional_string<'a>(
    body: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, HostError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(bad(format!("{key} must be a string"))),
    }
}

fn required_object<'a>(body: &'a Map<String, Value>, key: &str) -> Result<&'a Value, HostError> {
    match body.get(key) {
        Some(value) if value.is_object() => Ok(value),
        Some(_) => Err(bad(format!("{key} must be an object"))),
        None => Err(bad(format!("{key} is required"))),
    }
}

fn copy_string(
    body: &Map<String, Value>,
    owner: &mut Map<String, Value>,
    key: &str,
) -> Result<(), HostError> {
    owner.insert(
        key.to_owned(),
        Value::String(required_string(body, key)?.to_owned()),
    );
    Ok(())
}

fn copy_present(body: &Map<String, Value>, owner: &mut Map<String, Value>, keys: &[&str]) {
    for key in keys {
        if let Some(value) = body.get(*key).filter(|value| !value.is_null()) {
            owner.insert((*key).to_owned(), value.clone());
        }
    }
}

pub(super) fn database_id(body: &Map<String, Value>, host: &Host) -> Result<String, HostError> {
    let selector = optional_string(body, "database")?;
    if crate::exec::calling_app::active_database().is_some() {
        return super::database::selected_id(selector, host);
    }
    match selector {
        Some(selector) if valid_selector(selector) => Ok(selector.to_owned()),
        Some(_) => Err(bad("invalid database identifier")),
        None => Ok(host.owned.default_id().to_owned()),
    }
}

fn schemas_target(id: &str, body: &Map<String, Value>) -> Result<String, HostError> {
    let mut query = String::new();
    for key in ["include_full", "include_definition_ids"] {
        if flag(body, key)? {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(key);
            query.push_str("=true");
        }
    }
    let path = scoped(id, "schemas");
    if query.is_empty() {
        Ok(path)
    } else {
        Ok(format!("{path}?{query}"))
    }
}

fn flag(body: &Map<String, Value>, key: &str) -> Result<bool, HostError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(bad(format!("{key} must be a boolean"))),
    }
}

fn is_upgrading_response(response: &UdsResponse) -> bool {
    response.status == 503
        && serde_json::from_slice::<Value>(&response.body).is_ok_and(|v| {
            v.get("error").and_then(Value::as_str)
                == Some(lastdb_api::ErrorCode::Upgrading.as_str())
        })
}

fn scoped(id: &str, suffix: &str) -> String {
    format!("/api/databases/{id}/{suffix}")
}
