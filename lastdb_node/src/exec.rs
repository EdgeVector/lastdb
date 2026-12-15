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
mod key_states;
mod mutation;
mod prepare_stop_routes;
mod query;
mod reply;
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
        || matched.is::<DatabasesAcceptRoute>()
        || matched.database.is_some();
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
    if let Some(selector) = matched.database.as_deref() {
        if matched.is::<DatabaseWriteStatusRoute>() {
            return call!(DatabaseWriteStatusRoute, json, req, async |request| {
                database_write_status::write_status(request, selector, host)
            });
        }
        if matched.is::<DatabaseShareLinkRoute>() {
            return call!(DatabaseShareLinkRoute, no_body, req, |_request| {
                database_share::share_link(selector, host)
            });
        }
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

/// Shed, flush, cleanup, native status, the delete ledger, retention, and the
/// alternate-key index. Each acts on the database its request names.
async fn db_maintenance_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if matched.is::<AdminShedRoute>() {
        return call!(AdminShedRoute, optional_json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(database, false, ctx, host, admin_routes::admin_shed(host))
        });
    }
    if matched.is::<DbSchemasRoute>() {
        return call!(DbSchemasRoute, query_params, req, async |request| {
            scoped(
                request.database,
                false,
                ctx,
                host,
                admin_routes::db_schemas(host),
            )
        });
    }
    if matched.is::<DbFlushRoute>() {
        return call!(DbFlushRoute, optional_json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(
                database,
                false,
                ctx,
                host,
                admin_routes::db_flush(ctx, host),
            )
        });
    }
    if matched.is::<DbCleanupStatusRoute>() {
        return call!(DbCleanupStatusRoute, query_params, req, async |request| {
            scoped(request.database, false, ctx, host, async {
                admin_routes::db_cleanup_status(ctx, host)
            })
        });
    }
    if matched.is::<DbCleanupRequestRoute>() {
        return call!(DbCleanupRequestRoute, optional_json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(
                database,
                false,
                ctx,
                host,
                admin_routes::db_cleanup_request(request, ctx, host),
            )
        });
    }
    if matched.is::<DbStorageGetRoute>() {
        return call!(DbStorageGetRoute, query_params, req, async |request| {
            scoped(
                request.database,
                false,
                ctx,
                host,
                admin_routes::db_native_status(lastdb_api::DbStorageRequest::default(), ctx, host),
            )
        });
    }
    if matched.is::<DbStoragePostRoute>() {
        return call!(DbStoragePostRoute, optional_json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(
                database,
                false,
                ctx,
                host,
                admin_routes::db_native_status(request, ctx, host),
            )
        });
    }
    if matched.is::<DbDeleteLedgerRoute>() {
        return call!(DbDeleteLedgerRoute, query_params, req, async |request| {
            let database = request.database.clone();
            scoped(
                database,
                false,
                ctx,
                host,
                admin_routes::db_delete_ledger(request, host),
            )
        });
    }
    if matched.is::<DbSchemaRetentionRoute>() {
        return call!(DbSchemaRetentionRoute, json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(
                database,
                false,
                ctx,
                host,
                admin_routes::db_retention(request, ctx, host),
            )
        });
    }
    if matched.is::<DbAlternateKeysRoute>() {
        return call!(DbAlternateKeysRoute, json, req, async |request| {
            let database = named(request.database.as_ref());
            scoped(
                database,
                false,
                ctx,
                host,
                alternate_index_route::db_alternate_index(request, ctx, host),
            )
        });
    }
    // Health, the binds, the app API and the schema routes are answered before a request reaches here.
    crate::lastdb_uds::uds_router::not_found_response()
}
