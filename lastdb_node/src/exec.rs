//! Route dispatch through the contract's route markers, and the wall-clock timeout of each
//! handler, for `lastdbd`.
//!
//! Every handler takes the contract request type of its route and returns the contract reply
//! type or a contract [`lastdb_api::Error`]. The dispatcher parses the request, runs the
//! handler and writes the reply; every refusal is one `ErrorEnvelope`.

use std::future::Future;

use fold_db::access::AccessContext;
use lastdb_api::limits::headers::{IDEMPOTENCY_KEY, X_LASTDB_APP};
use lastdb_api::route::*;
use lastdb_api::{Error, ErrorCode, Route};

use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::Matched;

mod admin_routes;
mod alternate_index_route;
mod app_api;
mod app_bindings;
mod app_bindings_ext;
mod app_data;
mod backup_routes;
mod budget;
mod calling_app;
mod database_owned;
mod database_routes;
mod database_share;
mod database_write_status;
mod declared_members;
#[cfg(feature = "direct-r2-dev")]
pub mod ephemeral_r2;
mod key_states;
mod mutation;
mod prepare_stop_routes;
mod query;
mod reply;
#[cfg(feature = "direct-r2-dev")]
pub mod restored_read;
mod route_body;
mod schema_declare;
mod schema_names;
mod schema_routes;
mod status_reply;
mod store_contract;
mod store_errors;
mod uds_conn;
mod uds_server;
mod wire;

use database_routes::scoped;
use reply::{error_reply, reply};

pub use schema_declare::normalize_app_manifest_schema;
pub use uds_server::UdsServer;

pub(in crate::exec) use budget::{route_budget, with_handler_timeout_budget, within_budget};

/// Run one matched route on the runtime, within its budget.
pub(in crate::exec) fn block_on_route(
    handle: &tokio::runtime::Handle,
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    handle.block_on(execute_route(matched, req, ctx, host))
}

/// Run one matched route within its budget.
pub(in crate::exec) async fn execute_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    with_handler_timeout_budget(
        ctx,
        route_budget(matched),
        dispatch(matched, req, ctx, host),
    )
    .await
}

/// The reply of a handler future: its contract reply, or its refusal. The future lives on the
/// heap: some handler futures are large.
async fn run<R: Route>(fut: impl Future<Output = Result<R::Reply, Error>>) -> UdsResponse
where
    R::Reply: serde::Serialize,
{
    reply::<R>(Box::pin(fut).await)
}

/// Parse the request of route `$route` with the `route_body` parser of its body kind, then run
/// its handler. The handler takes `$route::Request` and answers `$route::Reply`; any other
/// request or reply type does not compile.
macro_rules! call {
    ($route:ty, $parse:ident, $req:expr, |$request:ident| $handler:expr) => {
        match route_body::$parse::<$route>($req) {
            Ok($request) => reply::<$route>($handler),
            Err(error) => error_reply(error),
        }
    };
    ($route:ty, $parse:ident, $req:expr, async |$request:ident| $handler:expr) => {
        match route_body::$parse::<$route>($req) {
            Ok($request) => run::<$route>($handler).await,
            Err(error) => error_reply(error),
        }
    };
}

/// Every route of both sockets, by its contract marker.
async fn dispatch(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    // The app API. Its handlers parse their own requests and answer in the same envelope.
    if matched.is::<ReadRoute>() {
        return app_api::read_route(req, ctx, host).await;
    }
    if matched.is::<WriteRoute>() {
        return app_api::write_route(req, ctx, host).await;
    }
    if matched.is::<ChangesRoute>() {
        return app_api::changes_route(req, ctx, host).await;
    }
    if matched.is::<DatabasesRoute>() {
        return app_api::databases_route(req, ctx, host).await;
    }
    if matched.is::<MailboxRoute>() {
        return app_api::mailbox_route(req, ctx, host).await;
    }
    if matched.is::<AppFeaturesRoute>() {
        return call!(AppFeaturesRoute, no_body, req, |_request| Ok::<_, Error>(
            app_api::app_features()
        ));
    }
    if matched.is::<AppVersionRoute>() {
        return call!(AppVersionRoute, no_body, req, |_request| Ok::<_, Error>(
            app_api::app_version(host)
        ));
    }
    if matched.is::<AppBindRoute>() {
        // The servers answer this route with their app bindings before they dispatch.
        return error_reply(Error::new(
            ErrorCode::Busy,
            "app database bindings are unavailable",
        ));
    }
    node_route(matched, req, ctx, host).await
}

/// Every owner route: the node, its databases, and the schema and store routes. The app
/// API's databases action calls the same handlers directly.
pub(in crate::exec) async fn node_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    // lint:fn-size-ok one flat dispatch arm per owner route of lastdb_api::ROUTES; splitting it
    // would only scatter the table.
    if matched.is::<VersionRoute>() {
        return match route_body::no_body::<VersionRoute>(req) {
            Ok(_) => crate::lastdb_uds::uds_router::version_response(),
            Err(error) => error_reply(error),
        };
    }
    if matched.is::<StatusRoute>() {
        return call!(StatusRoute, no_body, req, |_request| status_reply::status(
            host
        ));
    }
    if matched.is::<OpsRoute>() {
        return call!(OpsRoute, no_body, req, |_request| {
            let up = fold_db::clock::unix_millis()
                .saturating_sub(host.process_start_ts.saturating_mul(1000));
            Ok::<_, Error>(host.ops.snapshot(up))
        });
    }
    if matched.is::<SystemIdentityRoute>() {
        return call!(SystemIdentityRoute, no_body, req, |_request| {
            let pk = host.public_key();
            Ok::<_, Error>(lastdb_api::IdentityReply {
                user_id: pk.clone(),
                user_hash: host.user_hash.clone(),
                public_key: pk,
                account_id: Some(host.user_hash.clone()),
            })
        });
    }
    if matched.is::<SystemBootRoute>() {
        return call!(SystemBootRoute, no_body, req, |_request| Ok::<_, Error>(
            lastdb_api::BootReply {
                pid: std::process::id(),
                process_start_ms: host.process_start_ts.saturating_mul(1000),
                build: crate::version::build_version().to_owned(),
                restart_cause: lastdb_api::owner::RestartCauseClean,
            }
        ));
    }
    if matched.is::<AppsRegisterRoute>() {
        return call!(AppsRegisterRoute, json, req, |request| {
            calling_app::register(request, ctx, host)
        });
    }
    if matched.is::<AppsUnregisterRoute>() {
        return call!(AppsUnregisterRoute, json, req, |request| {
            calling_app::unregister(request, ctx, host)
        });
    }
    if matched.is::<CloudWakeRoute>() {
        return call!(CloudWakeRoute, no_body, req, |_request| {
            backup_routes::cloud_wake(ctx, host)
        });
    }
    if matched.is::<BackupSnapshotStatusRoute>() {
        return call!(BackupSnapshotStatusRoute, query_params, req, |request| {
            backup_routes::snapshot_status(request, ctx, host)
        });
    }
    if matched.is::<BackupSnapshotRequestRoute>() {
        return call!(BackupSnapshotRequestRoute, json, req, async |request| {
            backup_routes::snapshot_request(request, ctx, host)
        });
    }
    if matched.is::<SystemPrepareStopRoute>() {
        return call!(
            SystemPrepareStopRoute,
            optional_json,
            req,
            async |request| prepare_stop_routes::prepare_stop(request, ctx, host)
        );
    }
    if matched.is::<SystemPrepareStopCancelRoute>() {
        return call!(SystemPrepareStopCancelRoute, no_body, req, |_request| {
            prepare_stop_routes::prepare_stop_cancel(ctx)
        });
    }

    // Databases.
    let databases_route = matched.is::<DatabasesListRoute>()
        || matched.is::<DatabasesCreateRoute>()
        || matched.is::<DatabasesAcceptRoute>();
    if databases_route && !ctx.is_owner {
        return crate::lastdb_uds::uds_router::not_found_response();
    }
    if matched.is::<DatabasesListRoute>() {
        return call!(DatabasesListRoute, no_body, req, async |_request| {
            database_owned::list(host)
        });
    }
    if matched.is::<DatabasesCreateRoute>() {
        let idempotency_key = req.header(IDEMPOTENCY_KEY);
        return call!(DatabasesCreateRoute, json, req, async |request| {
            database_owned::create(request, idempotency_key, host)
        });
    }
    if matched.is::<DatabasesAcceptRoute>() {
        return call!(DatabasesAcceptRoute, json, req, async |request| {
            database_owned::accept(request, host)
        });
    }
    store_route(matched, req, ctx, host).await
}

/// The schema and store routes. Each acts on the database its request names (the `database`
/// member of the body, or the `database` query parameter of a GET), or on the default
/// database when it names none.
pub(in crate::exec) async fn store_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if matched.is::<ListSchemasRoute>() {
        return call!(ListSchemasRoute, query_params, req, async |request| {
            let database = request.database.clone();
            scoped(database, false, ctx, host, async {
                schema_routes::list_schemas(&request, host)
            })
        });
    }
    if matched.is::<GetSchemaRoute>() {
        let name = matched.name.as_deref().map(wire::percent_decode);
        return call!(GetSchemaRoute, query_params, req, async |request| {
            scoped(request.database, false, ctx, host, async {
                schema_routes::get_schema(name.as_deref().unwrap_or_default(), host)
            })
        });
    }
    if matched.is::<AppsDeclareSchemaRoute>() {
        let caller = req.header(X_LASTDB_APP);
        return call!(AppsDeclareSchemaRoute, strict, req, async |body| {
            let database = named(body.database.as_ref());
            scoped(
                database,
                true,
                ctx,
                host,
                schema_declare::declare(body, caller, host),
            )
        });
    }
    if matched.is::<SeedSystemSchemaRoute>() {
        return call!(SeedSystemSchemaRoute, strict, req, async |body| {
            let database = named(body.database.as_ref());
            scoped(
                database,
                true,
                ctx,
                host,
                admin_routes::seed_system(body, host),
            )
        });
    }
    if matched.is::<DropSchemaRoute>() {
        return call!(DropSchemaRoute, json, req, async |request| {
            let database = named(request.database());
            scoped(
                database,
                true,
                ctx,
                host,
                schema_routes::drop_schema(request, host),
            )
        });
    }
    db_maintenance_route(matched, req, ctx, host).await
}

/// The database a request body names, as the selector [`scoped`] takes.
fn named(database: Option<&lastdb_api::DatabaseName>) -> Option<String> {
    database.map(|name| name.0.clone())
}

// Declared after `call!` so that the module sees the macro.
mod db_routes;
use db_routes::db_maintenance_route;

/// Exercise the regular owner schema and app record paths inside an isolated fixture host.
#[cfg(feature = "direct-r2-dev")]
async fn write_direct_r2_fixture_record(host: &Host) -> Result<(), String> {
    use lastdb_api::{
        DatabasesSchema, DeclaredField, SchemaFieldValueType, SchemaRecordKeyDefinition,
        SchemaRecordKeyKind, SchemaRecordKeys, SeedSystemSchemaRequest,
    };
    let keys = SchemaRecordKeys::new(SchemaRecordKeyDefinition::new(SchemaRecordKeyKind::Hash));
    let mut schema = DatabasesSchema::new("R2FixtureRecord".into(), keys);
    schema.descriptive_name = Some(schema.name.clone());
    let mut field = DeclaredField::new(SchemaFieldValueType::String);
    field.version = Some(1);
    schema.fields.insert("value".into(), field);
    let mut request = SeedSystemSchemaRequest::new(schema);
    request.isolated_copy = true;
    admin_routes::seed_system(request, host)
        .await
        .map_err(|error| format!("offline fixture schema failed: {error:?}"))?;
    app_api::write_direct_r2_fixture_record(host, None, "offline direct R2").await
}

/// Stage the offline owner snapshot, then submit one record through the app API.
///
/// # Errors
/// Refuses a non-fresh home or a failed snapshot, record or bundle operation.
#[cfg(feature = "direct-r2-dev")]
pub async fn stage_dev_genesis_fixture(root: &std::path::Path) -> Result<String, String> {
    crate::log_sync::direct_r2::stage_dev_genesis_fixture(root, write_direct_r2_fixture_record)
        .await
        .map(|(id, _lock)| id)
}

#[cfg(feature = "direct-r2-dev")]
async fn verify_local_r2_record(host: &Host) -> Result<(), String> {
    app_api::edit_dev_fixture(host, "offline direct R2", None).await
}

/// Exercise a single generated record on two writers and a fresh recovery device.
///
/// # Errors
/// Refuses a non-disposable scope, partial publication, divergent edit or incomplete restore.
#[cfg(feature = "direct-r2-dev")]
pub async fn exchange_dev_fixture(root: &std::path::Path) -> Result<u64, String> {
    run_dev_exchange(root, false).await
}

/// Run the protected exchange with an optional checkpoint after both first files.
///
/// # Errors
/// Requires a fresh disposable exchange and the exact requested restore path.
#[cfg(feature = "direct-r2-dev")]
pub async fn run_dev_exchange(root: &std::path::Path, checkpoint: bool) -> Result<u64, String> {
    use crate::log_sync::direct_r2::DevGenesisJournal;

    DevGenesisJournal::exchange_fixture(root, checkpoint, app_api::edit_dev_fixture).await
}
