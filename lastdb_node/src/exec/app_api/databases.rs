//! The `databases` extension. Each action is one closed request and one typed reply.
//!
//! Most actions call the owner route's handler and parse its reply as the contract type of
//! the action. An owner refusal is already the contract error envelope and passes through.
//! The signed-log grant actions are served in `databases_chain`.

use std::time::Duration;

use fold_db::access::AccessContext;
use lastdb_api::{
    AcceptDatabaseLinkRequest, AppDeclareSchemaReply, AppDeclareSchemaRequest,
    CreateDatabaseRequest, DatabaseSelector, DatabaseWriteStatusRequest,
    DatabasesAcceptLinkRequest, DatabasesCreateRequest, DatabasesDatabaseReply,
    DatabasesDeclareRequest, DatabasesListReply, DatabasesRequest, DatabasesSchemasRequest,
    DatabasesShareLinkReply, DatabasesStatusReply, DatabasesWriteStatusRequest, Error, ErrorCode,
    ErrorEnvelope, SchemasListReply,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::{bad, ok};
use crate::exec::calling_app::active_app;
use crate::exec::database_routes;
use crate::exec::reply::HostError;
use crate::exec::with_handler_timeout_budget;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::valid_selector;
use crate::lastdb_uds::{admin_handler_timeout, handler_timeout, DATABASES_PATH};

const ACCEPT_PATH: &str = lastdb_api::limits::routes::DATABASES_ACCEPT;

/// A refusal of the extension: one made here, or the owner route's own error envelope.
pub(super) enum Refusal {
    Host(HostError),
    Owner {
        status: u16,
        envelope: ErrorEnvelope,
        retry_after: Option<u64>,
    },
}

impl From<HostError> for Refusal {
    fn from(error: HostError) -> Self {
        Self::Host(error)
    }
}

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

    fn json<T: Serialize>(
        method: &'static str,
        target: String,
        body: &T,
    ) -> Result<Self, HostError> {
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
        Err(Refusal::Host(error)) => super::fail(&error),
        Err(Refusal::Owner {
            status,
            envelope,
            retry_after,
        }) => super::respond_error(status, &envelope, retry_after),
    }
}

async fn run(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> Result<UdsResponse, Refusal> {
    let request = super::schema_metadata::authorize(&req.body)?;
    let bound = crate::exec::calling_app::active_database();
    if bound.is_some()
        && matches!(
            request,
            DatabasesRequest::Create(_) | DatabasesRequest::Accept(_)
        )
    {
        return Err(HostError::new(
            403,
            "use an unbound app socket to create or accept a database",
        )
        .into());
    }
    let budget = handler_timeout();
    Ok(match request {
        DatabasesRequest::List(_) => {
            let call = OwnerCall::empty("GET", DATABASES_PATH.to_owned());
            let reply: DatabasesListReply = owner(ctx, host, call, budget).await?;
            ok(&super::databases_contact::list_with_contact(
                reply,
                bound.as_deref(),
                host,
            )?)
        }
        DatabasesRequest::Create(request) => {
            let call = create_request(request, req)?;
            ok(&owner::<DatabasesDatabaseReply>(ctx, host, call, budget).await?)
        }
        DatabasesRequest::Accept(request) => {
            let call = accept_request(request)?;
            ok(&owner::<DatabasesDatabaseReply>(ctx, host, call, budget).await?)
        }
        DatabasesRequest::Schemas(request) => {
            let call = schemas_request(&request, host)?;
            let reply: SchemasListReply = owner(ctx, host, call, budget).await?;
            ok(&super::schema_metadata::restrict(reply))
        }
        DatabasesRequest::DeclareSchema(request) => {
            let call = declare_request(request, req, host)?;
            // declare_schema uses the admin budget the owner route uses. The route
            // wrapper is longer, so this deadline is the one that answers.
            let budget = admin_handler_timeout();
            ok(&owner::<AppDeclareSchemaReply>(ctx, host, call, budget).await?)
        }
        DatabasesRequest::ShareLink(request) => {
            let id = database_id(request.database.as_ref(), host)?;
            let call = OwnerCall::empty("POST", scoped(&id, "share/link"));
            ok(&owner::<DatabasesShareLinkReply>(ctx, host, call, budget).await?)
        }
        DatabasesRequest::WriteStatus(request) => {
            let call = write_status_request(request, host)?;
            ok(&owner::<DatabasesStatusReply>(ctx, host, call, budget).await?)
        }
        // The chain actions sign through the store; their futures are large, so
        // they live on the heap rather than in this route's state.
        chain => Box::pin(super::databases_chain::run(chain, req, ctx, host)).await?,
    })
}

/// Call the owner route and parse its reply as `T`. An owner refusal passes through.
async fn owner<T: DeserializeOwned>(
    ctx: &AccessContext,
    host: &Host,
    call: OwnerCall,
    budget: Duration,
) -> Result<T, Refusal> {
    let mut inner = call.request();
    let response = with_handler_timeout_budget(
        ctx,
        budget,
        database_routes::execute_database_request(&mut inner, ctx, host),
    )
    .await;
    if !(200..300).contains(&response.status) {
        return Err(owner_refusal(&response));
    }
    serde_json::from_slice(&response.body)
        .map_err(|_| HostError::internal("owner reply does not match the contract").into())
}

/// The owner route's error envelope at the app API's status. A payment refusal is
/// permission_denied's status so its message is not replaced by "internal error".
fn owner_refusal(response: &UdsResponse) -> Refusal {
    let Ok(envelope) = serde_json::from_slice::<ErrorEnvelope>(&response.body) else {
        return HostError::internal("owner refusal does not match the contract").into();
    };
    let status = lastdb_api::normalize_status(if response.status == 402 {
        403
    } else {
        response.status
    });
    if status == 500 {
        return Refusal::Owner {
            status,
            envelope: Error::new(ErrorCode::Internal, "internal error").into(),
            retry_after: None,
        };
    }
    Refusal::Owner {
        status,
        envelope,
        retry_after: retry_after(response),
    }
}

fn retry_after(response: &UdsResponse) -> Option<u64> {
    response.headers.iter().find_map(|(name, value)| {
        name.eq_ignore_ascii_case(lastdb_api::limits::headers::RETRY_AFTER)
            .then(|| value.parse().ok())
            .flatten()
    })
}

fn required<'a>(value: &'a str, key: &str) -> Result<&'a str, HostError> {
    if value.is_empty() {
        return Err(bad(format!("{key} is required")));
    }
    Ok(value)
}

fn create_request(
    request: DatabasesCreateRequest,
    req: &UdsRequest,
) -> Result<OwnerCall, HostError> {
    required(&request.name, "name")?;
    let body = CreateDatabaseRequest {
        name: request.name,
        database_id: request.database_id,
    };
    let call = OwnerCall::json("POST", DATABASES_PATH.to_owned(), &body)?;
    Ok(
        match req.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY) {
            Some(key) => call.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY, key),
            None => call,
        },
    )
}

fn accept_request(request: DatabasesAcceptLinkRequest) -> Result<OwnerCall, HostError> {
    required(&request.link, "link")?;
    let body = AcceptDatabaseLinkRequest {
        link: request.link,
        name: request.name,
    };
    OwnerCall::json("POST", ACCEPT_PATH.to_owned(), &body)
}

fn schemas_request(request: &DatabasesSchemasRequest, host: &Host) -> Result<OwnerCall, HostError> {
    let id = database_id(request.database.as_ref(), host)?;
    let flags = [
        ("include_full", request.include_full),
        ("include_definition_ids", request.include_definition_ids),
    ];
    let query: Vec<String> = flags
        .iter()
        .filter(|(_, on)| on.unwrap_or(false))
        .map(|(key, _)| format!("{key}=true"))
        .collect();
    let path = scoped(&id, "schemas");
    Ok(OwnerCall::empty(
        "GET",
        if query.is_empty() {
            path
        } else {
            format!("{path}?{}", query.join("&"))
        },
    ))
}

fn declare_request(
    request: DatabasesDeclareRequest,
    req: &UdsRequest,
    host: &Host,
) -> Result<OwnerCall, HostError> {
    // The databases extension is the permission. The read and write lists
    // govern /v1/read and /v1/write. A missing or empty name is the owner
    // handler's refusal, and that handler requires the namespace to match app_id.
    // Cross-namespace `field_keys` rules (preserving installed marks, additive
    // sparse keys, refusing conflicting edits with 403) are enforced canonically
    // in `schema_declare`.
    let app_id = declared_app_id(request.app_id)?;
    let header_app = req
        .header(lastdb_api::limits::headers::X_LASTDB_APP)
        .map(str::trim)
        .filter(|id| !id.is_empty());
    let caller = active_app()
        .map(|app| app.app.clone())
        .or_else(|| header_app.map(str::to_owned));
    if let Some(caller) = caller {
        let namespace = app_id.trim();
        if namespace != caller && request.retention.is_some() {
            return Err(HostError::new(
                403,
                format!("app '{caller}' may not configure retention on namespace '{namespace}'"),
            ));
        }
    }
    let id = database_id(request.database.as_ref(), host)?;
    let body = AppDeclareSchemaRequest {
        app_id,
        schema: request.schema,
        intent: request.intent,
        retention: request.retention,
    };
    let call = OwnerCall::json("POST", scoped(&id, "apps/declare-schema"), &body)?;
    Ok(match header_app {
        Some(app) => call.header(lastdb_api::limits::headers::X_LASTDB_APP, app),
        None => call,
    })
}

/// On the app socket a present `app_id` is the schema namespace. Omit it and the
/// calling app's id is used. The owner socket requires the field. The owner handler
/// requires the schema namespace to match.
fn declared_app_id(app_id: Option<String>) -> Result<String, HostError> {
    if let Some(app) = active_app() {
        return Ok(app_id.unwrap_or_else(|| app.app.clone()));
    }
    match app_id {
        Some(id) if !id.is_empty() => Ok(id),
        _ => Err(bad("app_id is required")),
    }
}

/// The status of a write that waits, on any database.
fn write_status_request(
    request: DatabasesWriteStatusRequest,
    host: &Host,
) -> Result<OwnerCall, HostError> {
    required(&request.mutation_id, "mutation_id")?;
    let id = database_id(request.database.as_ref(), host)?;
    let body = DatabaseWriteStatusRequest {
        mutation_id: request.mutation_id,
    };
    OwnerCall::json("POST", scoped(&id, "write/status"), &body)
}

/// The id of the database `selector` names, or the default database's.
pub(super) fn database_id(
    selector: Option<&DatabaseSelector>,
    host: &Host,
) -> Result<String, HostError> {
    let selector = selector.map(|s| s.0.as_str());
    if crate::exec::calling_app::active_database().is_some() {
        return super::database::selected_id(selector, host);
    }
    match selector {
        Some(selector) if valid_selector(selector) => Ok(selector.to_owned()),
        Some(_) => Err(bad("invalid database identifier")),
        None => Ok(host.owned.default_id().to_owned()),
    }
}

fn scoped(id: &str, suffix: &str) -> String {
    format!("/api/databases/{id}/{suffix}")
}
