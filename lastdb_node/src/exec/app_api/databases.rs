//! The `databases` extension. Each action is one closed request and one typed reply.
//!
//! Most actions call the owner route's handler and parse its reply as the contract type of
//! the action. An owner refusal is already the contract error envelope and passes through.
//! The signed-log grant actions are served in `databases_chain`.

use std::future::Future;
use std::time::Duration;

use fold_db::access::AccessContext;
use lastdb_api::{
    AcceptDatabaseLinkRequest, AppDeclareSchemaRequest, CreateDatabaseRequest, DatabaseSelector,
    DatabaseWriteStatusRequest, DatabasesAcceptLinkRequest, DatabasesCreateRequest,
    DatabasesDeclareRequest, DatabasesRequest, DatabasesSchemasRequest,
    DatabasesWriteStatusRequest, Error, ErrorCode, ListSchemasQuery,
};

use super::{bad, ok};
use crate::exec::calling_app::active_app;
use crate::exec::reply::{error_reply, HostError};
use crate::exec::{
    database_owned, database_routes, database_share, database_write_status, schema_declare,
    schema_routes, within_budget,
};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::valid_selector;
use crate::lastdb_uds::{admin_handler_timeout, handler_timeout};

type DatabasesRoute = lastdb_api::route::DatabasesRoute;

/// A refusal of the extension: one made here, or the owner handler's contract error.
pub(super) enum Refusal {
    Host(HostError),
    Owner(Error),
}

impl From<HostError> for Refusal {
    fn from(error: HostError) -> Self {
        Self::Host(error)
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
        Err(Refusal::Owner(error)) => error_reply(error),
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
            ErrorCode::PermissionDenied,
            "use an unbound app socket to create or accept a database",
        )
        .into());
    }
    let budget = handler_timeout();
    Ok(match request {
        DatabasesRequest::List(_) => {
            let reply = owner(ctx, budget, database_owned::list(host)).await?;
            ok::<DatabasesRoute>(bound_list(reply, bound.as_deref()))
        }
        DatabasesRequest::Create(request) => {
            let body = create_body(request)?;
            let key = req.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY);
            let created = database_owned::create(body, key, host);
            ok::<DatabasesRoute>(owner(ctx, budget, created).await?)
        }
        DatabasesRequest::Accept(request) => {
            let accepted = database_owned::accept(accept_body(request)?, host);
            ok::<DatabasesRoute>(owner(ctx, budget, accepted).await?)
        }
        DatabasesRequest::Schemas(request) => {
            let (id, query) = schemas_query(&request, host)?;
            let listed = database_routes::within(&id, false, host, async {
                schema_routes::list_schemas(&query, host)
            });
            let reply = owner(ctx, budget, listed).await?;
            ok::<DatabasesRoute>(super::schema_metadata::restrict(reply))
        }
        DatabasesRequest::DeclareSchema(request) => {
            crate::exec::declared_members::known_schema_members(&req.body, &request.schema)
                .map_err(|message| {
                    super::refused_body(format!("invalid databases body: {message}"))
                })?;
            let (id, body, caller) = declare_body(request, req, host)?;
            let declared = database_routes::within(
                &id,
                true,
                host,
                schema_declare::declare(body, caller.as_deref(), host),
            );
            // declare_schema uses the admin budget the owner route uses. The route
            // wrapper is longer, so this deadline is the one that answers.
            ok::<DatabasesRoute>(owner(ctx, admin_handler_timeout(), declared).await?)
        }
        DatabasesRequest::ShareLink(request) => {
            let id = database_id(request.database.as_ref(), host)?;
            let linked = async { database_share::share_link(&id, host) };
            ok::<DatabasesRoute>(owner(ctx, budget, linked).await?)
        }
        DatabasesRequest::WriteStatus(request) => {
            let (id, body) = write_status_body(request, host)?;
            let status = database_write_status::write_status(body, &id, host);
            ok::<DatabasesRoute>(owner(ctx, budget, status).await?)
        }
        // The chain actions sign through the store; their futures are large, so
        // they live on the heap rather than in this route's state.
        chain => Box::pin(super::databases_chain::run(chain, req, ctx, host)).await?,
    })
}

/// Run an owner handler within `budget`. The databases routes are the owner's; a caller
/// that is not the owner reaches none of them.
async fn owner<T>(
    ctx: &AccessContext,
    budget: Duration,
    handler: impl Future<Output = Result<T, Error>>,
) -> Result<T, Refusal> {
    if !ctx.is_owner {
        return Err(Refusal::Owner(Error::new(ErrorCode::NotFound, "not found")));
    }
    // The owner handlers' futures are large (create and accept run the log-sync birth and
    // catch-up). Inline in this handler's future they overflow the stack of the app socket
    // task; on the heap they do not, as on the owner route's own path.
    within_budget(ctx, budget, Box::pin(handler))
        .await
        .map_err(Refusal::Owner)
}

fn required<'a>(value: &'a str, key: &str) -> Result<&'a str, HostError> {
    if value.is_empty() {
        return Err(bad(format!("{key} is required")));
    }
    Ok(value)
}

fn create_body(request: DatabasesCreateRequest) -> Result<CreateDatabaseRequest, HostError> {
    required(&request.name, "name")?;
    Ok(CreateDatabaseRequest {
        name: request.name,
        database: request.database,
    })
}

fn accept_body(
    request: DatabasesAcceptLinkRequest,
) -> Result<AcceptDatabaseLinkRequest, HostError> {
    required(&request.link, "link")?;
    Ok(AcceptDatabaseLinkRequest {
        link: request.link,
        name: request.name,
    })
}

fn schemas_query(
    request: &DatabasesSchemasRequest,
    host: &Host,
) -> Result<(String, ListSchemasQuery), HostError> {
    let id = database_id(request.database.as_ref(), host)?;
    let query = ListSchemasQuery {
        database: None,
        include_full: request.include_full,
        include_definition_ids: request.include_definition_ids,
        include_definitions: None,
    };
    Ok((id, query))
}

/// The database, the owner request and the calling app of a schema declaration.
fn declare_body(
    request: DatabasesDeclareRequest,
    req: &UdsRequest,
    host: &Host,
) -> Result<(String, AppDeclareSchemaRequest, Option<String>), HostError> {
    // The databases extension is the permission. The read and write lists
    // govern /app/v6/read and /app/v6/write. A missing or empty name is the owner
    // handler's refusal, and that handler requires the namespace to match app_id.
    // Cross-namespace `field_keys` rules (preserving installed marks, additive
    // sparse keys, refusing conflicting edits with 403) are enforced canonically
    // in `schema_declare`.
    let app_id = declared_app_id(request.app_id)?;
    let header_app = req
        .header(lastdb_api::limits::headers::X_LASTDB_APP)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    let caller = active_app()
        .map(|app| app.app.clone())
        .or_else(|| header_app.clone());
    if let Some(caller) = caller {
        let namespace = app_id.trim();
        if namespace != caller && request.retention.is_some() {
            return Err(HostError::new(
                ErrorCode::PermissionDenied,
                format!("app '{caller}' may not configure retention on namespace '{namespace}'"),
            ));
        }
    }
    let id = database_id(request.database.as_ref(), host)?;
    let body = AppDeclareSchemaRequest {
        database: None,
        app_id,
        schema: request.schema,
        intent: request.intent,
        retention: request.retention,
    };
    Ok((id, body, header_app))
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
fn write_status_body(
    request: DatabasesWriteStatusRequest,
    host: &Host,
) -> Result<(String, DatabaseWriteStatusRequest), HostError> {
    required(&request.mutation_id, "mutation_id")?;
    let id = database_id(request.database.as_ref(), host)?;
    let body = DatabaseWriteStatusRequest {
        mutation_id: request.mutation_id,
    };
    Ok((id, body))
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

/// The database list of one socket. A bound app socket sees only its database, as the
/// default one.
fn bound_list(
    mut reply: lastdb_api::DatabasesListReply,
    bound: Option<&str>,
) -> lastdb_api::DatabasesListReply {
    if let Some(bound) = bound {
        reply.databases.retain(|row| row.id == bound);
        if let Some(row) = reply.databases.first_mut() {
            row.default = Some(true);
        }
    }
    reply
}
