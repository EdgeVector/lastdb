//! Database selection and scoped request dispatch on the owner socket.

use super::app_api::Target;
use super::*;
use crate::lastdb_uds::uds_router::{self, ControlRoute};
use crate::lastdb_uds::{split_database_path, DATABASES_PATH};
use crate::log_sync::WritePath;

/// Dispatch a database registry operation, or a schema read, seed, drop,
/// installer placement, or store maintenance call, on the explicitly selected database. Record reads and
/// writes use `/v1`.
pub(in crate::exec) async fn execute_database_request(
    req: &mut UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if !ctx.is_owner {
        return content_free(404, "Not Found");
    }
    match (req.method.as_str(), req.target.as_str()) {
        ("GET", DATABASES_PATH) => return database_owned::list(ctx, host).await,
        ("POST", DATABASES_PATH) => return database_owned::create(req, ctx, host).await,
        ("POST", database_owned::SPEC_PATH) => {
            return database_owned::bind(req, ctx, host).await;
        }
        ("POST", database_owned::ACCEPT_PATH) => {
            return database_owned::accept(req, ctx, host).await;
        }
        _ => {}
    }
    if let Some((selector, word)) = status_selector(req) {
        return super::database_received::write_status(req, ctx, host, selector, word).await;
    }
    if let Some(selector) = submission_selector(req) {
        return run_submission(selector, req, ctx, host).await;
    }
    if let Some(selector) = change_selector(req) {
        return run_change(selector, req, ctx, host).await;
    }
    let Some((selector, path)) = split_database_path(&req.target) else {
        return content_free(404, "Not Found");
    };
    if matches!(
        path,
        "write/status" | "submissions/status" | "submissions" | "change"
    ) {
        return uds_router::method_not_allowed_response("POST");
    }
    if let Some(route) = super::database_share::Route::parse(path) {
        return super::database_share::execute(route, req, ctx, host, selector);
    }
    let selector = selector.to_owned();
    req.target = format!("/api/{path}");
    let route = match uds_router::route(req) {
        ControlRoute::Data(route) if is_scoped_operation(route) => route,
        ControlRoute::MethodNotAllowed { allow } => {
            return uds_router::method_not_allowed_response(allow);
        }
        _ => return content_free(404, "Not Found"),
    };
    // Every database of this node is reached through the one selector of the `/v1` calls.
    let target = match super::app_api::target(Some(&selector), host) {
        Ok(target) => target,
        Err(error) => return render(Err(error), ctx),
    };
    if let Some(refusal) = schema_change_refusal(route, &target, host).await {
        return render(Err(refusal), ctx);
    }
    host.with_records(
        target.store,
        super::execute_data_route_with_timeout(route, req, ctx, host),
    )
    .await
}

/// A schema declaration, seed or drop is a write this node signs on its own stream. The
/// node asks what its key may do in the database, as the write call does, and refuses the
/// change where it may not write directly. A device that may, but whose store does not hold
/// the birth yet, waits for it: the store signs the change in its commit, and every entry
/// cites the birth.
async fn schema_change_refusal(
    route: DataRoute,
    target: &Target,
    host: &Host,
) -> Option<HostError> {
    if !is_schema_change(route) {
        return None;
    }
    match crate::log_sync::write_path(host, &target.id, &target.store).await {
        Ok(WritePath::Direct) => {}
        Ok(WritePath::Propose | WritePath::Neither) => {
            return Some(HostError::new(
                403,
                "this node's key may not change the schemas of this database",
            ));
        }
        Err(_) => {
            return Some(HostError::new(
                503,
                "the grants of this database are unavailable",
            ))
        }
    }
    crate::database_author::of(&host.home, &target.id)
        .is_some_and(|author| author.birth().is_none())
        .then(HostError::birth_pending)
}

/// Bounded mutation and sharing requests can leave the socket worker.
pub(in crate::exec) fn is_deferred_database_request(req: &UdsRequest) -> bool {
    status_selector(req).is_some()
        || submission_selector(req).is_some()
        || change_selector(req).is_some()
        || split_database_path(&req.target)
            .is_some_and(|(_, path)| super::database_share::Route::parse(path).is_some())
}

pub(in crate::exec) async fn execute_deferred_database_request(
    req: &mut UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if !ctx.is_owner {
        return content_free(404, "Not Found");
    }
    if let Some((selector, word)) = status_selector(req) {
        return with_handler_timeout_budget(ctx, handler_timeout(), async {
            super::database_received::write_status(req, ctx, host, selector, word).await
        })
        .await;
    }
    if let Some(selector) = submission_selector(req) {
        return with_handler_timeout_budget(ctx, handler_timeout(), async {
            run_submission(selector, req, ctx, host).await
        })
        .await;
    }
    if let Some(selector) = change_selector(req) {
        return with_handler_timeout_budget(ctx, handler_timeout(), async {
            run_change(selector, req, ctx, host).await
        })
        .await;
    }
    if let Some((selector, route)) = split_database_path(&req.target)
        .and_then(|(selector, path)| Some((selector, super::database_share::Route::parse(path)?)))
    {
        return with_handler_timeout_budget(ctx, handler_timeout(), async {
            super::database_share::execute(route, req, ctx, host, selector)
        })
        .await;
    }
    content_free(404, "Not Found")
}

/// The status call of a pending write, for any database: `write/status`. The older
/// `submissions/status` is the same call; it names a write that waits `submitted`.
fn status_selector(req: &UdsRequest) -> Option<(&str, &'static str)> {
    let (selector, path) = split_database_path(&req.target)?;
    if req.method != "POST" {
        return None;
    }
    match path {
        "write/status" => Some((selector, "pending")),
        "submissions/status" => Some((selector, "submitted")),
        _ => None,
    }
}

fn submission_selector(req: &UdsRequest) -> Option<&str> {
    let (selector, path) = split_database_path(&req.target)?;
    (req.method == "POST" && path == "submissions").then_some(selector)
}

fn change_selector(req: &UdsRequest) -> Option<&str> {
    let (selector, path) = split_database_path(&req.target)?;
    (req.method == "POST" && path == "change").then_some(selector)
}

async fn run_submission(
    selector: &str,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    super::database_received::submit_signed(req, ctx, host, selector).await
}

/// One change to one record: applied where this node may write directly, queued as a
/// proposal where it may only propose (see `database_received`).
async fn run_change(
    selector: &str,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    super::database_received::change_record(req, ctx, host, selector).await
}

fn is_database_operation(route: DataRoute) -> bool {
    matches!(route, DataRoute::GetSchema | DataRoute::ListSchemas)
}

/// Maintenance and reports of the store this node holds of a database. They act on the
/// local store, so they run for every database of the node.
fn is_store_operation(route: DataRoute) -> bool {
    matches!(
        route,
        DataRoute::AdminShed
            | DataRoute::DbSchemas
            | DataRoute::DbFlush
            | DataRoute::DbCleanup
            | DataRoute::DbNativeStatus
            | DataRoute::DbDeleteLedger
            | DataRoute::DbSchemaRetention
            | DataRoute::DbAlternateIndex
    )
}

/// A change of the schemas of a database.
fn is_schema_change(route: DataRoute) -> bool {
    matches!(
        route,
        DataRoute::SeedSystemSchema | DataRoute::DropSchema | DataRoute::AppsDeclareSchema
    )
}

fn is_scoped_operation(route: DataRoute) -> bool {
    is_database_operation(route) || is_store_operation(route) || is_schema_change(route)
}
