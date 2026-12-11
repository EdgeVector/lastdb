//! Route dispatch through the contract's route markers, and the wall-clock timeout of each
//! handler, for `lastdbd`.
//!
//! Every handler takes the contract request type of its route and returns the contract reply
//! type or a contract [`lastdb_api::Error`]. The dispatcher parses the request, runs the
//! handler and writes the reply; every refusal is one `ErrorEnvelope`.

use std::future::Future;
use std::time::Duration;

use fold_db::access::AccessContext;
use lastdb_api::limits::headers::{IDEMPOTENCY_KEY, X_LASTDB_APP};
use lastdb_api::route::*;
use lastdb_api::{Error, ErrorCode};

use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::Matched;
use crate::lastdb_uds::{admin_handler_timeout, handler_timeout};

mod admin_routes;
mod alternate_index_route;
mod app_api;
mod app_bindings;
mod app_bindings_ext;
mod app_data;
mod backup_routes;
mod calling_app;
mod database_owned;
mod database_routes;
mod database_share;
mod database_write_status;
mod key_states;
mod mutation;
mod prepare_stop_routes;
mod query;
mod reply;
mod route_body;
mod schema_declare;
mod schema_routes;
mod status_reply;
mod uds_server;
mod wire;

use reply::{error_reply, reply};

pub use schema_declare::normalize_app_manifest_schema;
pub use uds_server::UdsServer;

/// Run `fut` within `budget`. Past it the reply is a `busy` refusal.
pub(in crate::exec) async fn with_handler_timeout_budget<F: Future<Output = UdsResponse>>(
    ctx: &AccessContext,
    budget: Duration,
    fut: F,
) -> UdsResponse {
    tokio::time::timeout(budget, fut).await.unwrap_or_else(|_| {
        tracing::warn!(
            caller = %ctx.user_id,
            timeout_secs = budget.as_secs(),
            "uds handler deadline exceeded; returning 503"
        );
        error_reply(Error::new(
            ErrorCode::Busy,
            "node is busy: handler deadline exceeded; retry after 1s",
        ))
    })
}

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
async fn run<T: serde::Serialize>(fut: impl Future<Output = Result<T, Error>>) -> UdsResponse {
    reply(Box::pin(fut).await)
}

/// Parse the request of a route, then run its handler.
macro_rules! call {
    ($parsed:expr, |$request:ident| $handler:expr) => {
        match $parsed {
            Ok($request) => reply($handler),
            Err(error) => error_reply(error),
        }
    };
    ($parsed:expr, async |$request:ident| $handler:expr) => {
        match $parsed {
            Ok($request) => run($handler).await,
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
/// API's databases action reaches these through [`database_routes::execute_database_request`].
pub(in crate::exec) async fn node_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    // lint:fn-size-ok one flat dispatch arm per owner route of lastdb_api::ROUTES; splitting it
    // would only scatter the table.
    use route_body::{json, no_body, optional_json};

    if matched.is::<VersionRoute>() {
        return crate::lastdb_uds::uds_router::version_response();
    }
    if matched.is::<StatusRoute>() {
        return call!(no_body(req), |_request| status_reply::status(ctx, host));
    }
    if matched.is::<OpsRoute>() {
        return call!(no_body(req), |_request| {
            let up = fold_db::clock::unix_secs().saturating_sub(host.process_start_ts);
            Ok::<_, Error>(host.ops.snapshot(up, ctx.user_id.clone()))
        });
    }
    if matched.is::<SystemAutoIdentityRoute>() {
        return call!(no_body(req), |_request| {
            let pk = host.public_key();
            Ok::<_, Error>(lastdb_api::AutoIdentityReply {
                user_id: pk.clone(),
                user_hash: host.user_hash.clone(),
                public_key: pk,
            })
        });
    }
    if matched.is::<SystemBootIdentityRoute>() {
        return call!(no_body(req), |_request| Ok::<_, Error>(
            lastdb_api::BootIdentityReply {
                pid: std::process::id(),
                process_start_ts: host.process_start_ts,
                build: crate::version::build_version().to_owned(),
                restart_cause: "clean".to_owned(),
            }
        ));
    }
    if matched.is::<AppsRegisterRoute>() {
        return call!(json(req), |request| calling_app::register(
            request, ctx, host
        ));
    }
    if matched.is::<AppsUnregisterRoute>() {
        return call!(json(req), |request| calling_app::unregister(
            request, ctx, host
        ));
    }
    if matched.is::<CloudWakeRoute>() {
        return call!(no_body(req), |_request| backup_routes::cloud_wake(
            ctx, host
        ));
    }
    if matched.is::<BackupSnapshotStatusRoute>() {
        return call!(route_body::backup_snapshot_query(req), |request| {
            backup_routes::snapshot_status(request, ctx, host)
        });
    }
    if matched.is::<BackupSnapshotRequestRoute>() {
        return call!(json(req), async |request| backup_routes::snapshot_request(
            request, ctx, host
        ));
    }
    if matched.is::<SystemPrepareStopRoute>() {
        return call!(optional_json(req), async |request| {
            prepare_stop_routes::prepare_stop(request, ctx, host)
        });
    }
    if matched.is::<SystemPrepareStopCancelRoute>() {
        return call!(no_body(req), |_request| {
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
        return call!(no_body(req), async |_request| database_owned::list(
            ctx, host
        ));
    }
    if matched.is::<DatabasesCreateRoute>() {
        let idempotency_key = req.header(IDEMPOTENCY_KEY);
        return call!(json(req), async |request| database_owned::create(
            request,
            idempotency_key,
            ctx,
            host
        ));
    }
    if matched.is::<DatabasesAcceptRoute>() {
        return call!(json(req), async |request| database_owned::accept(
            request, ctx, host
        ));
    }
    if let Some(selector) = matched.database.as_deref() {
        if matched.is::<DatabaseWriteStatusRoute>() {
            return call!(json(req), async |request| {
                database_write_status::write_status(request, selector, host)
            });
        }
        if matched.is::<DatabaseShareLinkRoute>() {
            return call!(no_body(req), |_request| database_share::share_link(
                selector, ctx, host
            ));
        }
        return database_routes::in_database(selector, matched, req, ctx, host).await;
    }
    store_route(matched, req, ctx, host).await
}

/// The schema and store routes. They act on the database the request runs in: the one
/// `/api/databases/{database}/...` names, or the default database.
pub(in crate::exec) async fn store_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    use route_body::{json, no_body, optional_json};

    if matched.is::<ListSchemasRoute>() || matched.is::<DatabaseListSchemasRoute>() {
        return call!(route_body::list_schemas_query(req), |request| {
            schema_routes::list_schemas(request, ctx, host)
        });
    }
    if matched.is::<GetSchemaRoute>() || matched.is::<DatabaseGetSchemaRoute>() {
        let name = matched.name.as_deref().map(wire::percent_decode);
        return call!(no_body(req), |_request| schema_routes::get_schema(
            name.as_deref().unwrap_or_default(),
            ctx,
            host
        ));
    }
    if matched.is::<AppsDeclareSchemaRoute>() || matched.is::<DatabaseAppsDeclareSchemaRoute>() {
        let caller = req.header(X_LASTDB_APP);
        return call!(json(req), async |request| schema_declare::declare(
            request, caller, ctx, host
        ));
    }
    if matched.is::<SeedSystemSchemaRoute>() || matched.is::<DatabaseSeedSystemSchemaRoute>() {
        return call!(json(req), async |request| admin_routes::seed_system(
            request, ctx, host
        ));
    }
    if matched.is::<DropSchemaRoute>() || matched.is::<DatabaseDropSchemaRoute>() {
        return call!(json(req), async |request| schema_routes::drop_schema(
            request, ctx, host
        ));
    }
    if matched.is::<AdminShedRoute>() || matched.is::<DatabaseAdminShedRoute>() {
        return call!(no_body(req), async |_request| admin_routes::admin_shed(
            ctx, host
        ));
    }
    if matched.is::<DbSchemasRoute>() || matched.is::<DatabaseDbSchemasRoute>() {
        return call!(no_body(req), async |_request| admin_routes::db_schemas(
            ctx, host
        ));
    }
    if matched.is::<DbFlushRoute>() || matched.is::<DatabaseDbFlushRoute>() {
        return call!(no_body(req), async |_request| admin_routes::db_flush(
            ctx, host
        ));
    }
    if matched.is::<DbCleanupStatusRoute>() || matched.is::<DatabaseDbCleanupStatusRoute>() {
        return call!(no_body(req), |_request| admin_routes::db_cleanup_status(
            ctx, host
        ));
    }
    if matched.is::<DbCleanupRequestRoute>() || matched.is::<DatabaseDbCleanupRequestRoute>() {
        return call!(optional_json(req), async |request| {
            admin_routes::db_cleanup_request(request, ctx, host)
        });
    }
    if matched.is::<DbNativeStatusGetRoute>() || matched.is::<DatabaseDbNativeStatusGetRoute>() {
        return call!(no_body(req), async |_request| {
            admin_routes::db_native_status(lastdb_api::DbNativeStatusRequest::default(), ctx, host)
        });
    }
    if matched.is::<DbNativeStatusPostRoute>() || matched.is::<DatabaseDbNativeStatusPostRoute>() {
        return call!(optional_json(req), async |request| {
            admin_routes::db_native_status(request, ctx, host)
        });
    }
    if matched.is::<DbDeleteLedgerRoute>() || matched.is::<DatabaseDbDeleteLedgerRoute>() {
        return call!(route_body::delete_ledger_query(req), async |request| {
            admin_routes::db_delete_ledger(request, ctx, host)
        });
    }
    if matched.is::<DbSchemaRetentionRoute>() || matched.is::<DatabaseDbSchemaRetentionRoute>() {
        return call!(json(req), async |request| admin_routes::db_retention(
            request, ctx, host
        ));
    }
    if matched.is::<DbAlternateIndexRoute>() || matched.is::<DatabaseDbAlternateIndexRoute>() {
        return call!(json(req), async |request| {
            alternate_index_route::db_alternate_index(request, ctx, host)
        });
    }
    // Health, the binds and the app API are answered before a request reaches here.
    crate::lastdb_uds::uds_router::not_found_response()
}

/// The wall-clock budget of one route.
#[must_use]
pub(in crate::exec) fn route_budget(matched: &Matched) -> Duration {
    let admin = matched.is::<DbSchemasRoute>()
        || matched.is::<DatabaseDbSchemasRoute>()
        || matched.is::<DbDeleteLedgerRoute>()
        || matched.is::<DatabaseDbDeleteLedgerRoute>()
        || matched.is::<DbAlternateIndexRoute>()
        || matched.is::<DatabaseDbAlternateIndexRoute>()
        || matched.is::<AppsDeclareSchemaRoute>()
        || matched.is::<DatabaseAppsDeclareSchemaRoute>()
        || matched.is::<DropSchemaRoute>()
        || matched.is::<DatabaseDropSchemaRoute>()
        || matched.is::<BackupSnapshotStatusRoute>()
        || matched.is::<BackupSnapshotRequestRoute>()
        || matched.is::<CloudWakeRoute>();
    if admin {
        admin_handler_timeout()
    } else if matched.is::<StatusRoute>() || matched.is::<OpsRoute>() {
        Duration::from_secs(2)
    } else if matched.is::<AdminShedRoute>() || matched.is::<DatabaseAdminShedRoute>() {
        Duration::from_secs(60)
    } else if matched.is::<SystemBootIdentityRoute>() {
        Duration::from_secs(1)
    } else if matched.is::<SystemPrepareStopRoute>() {
        // The handler applies its own deadline (`deadline_ms`, at most `MAX_DEADLINE_MS`);
        // this budget only keeps the reply an error envelope.
        Duration::from_millis(crate::prepare_stop::MAX_DEADLINE_MS)
            .saturating_add(admin_handler_timeout())
    } else if matched.is::<DatabasesRoute>() || matched.is::<MailboxRoute>() {
        // The handler applies the real deadline. This budget only keeps the reply an
        // error envelope.
        admin_handler_timeout().saturating_add(handler_timeout())
    } else {
        handler_timeout()
    }
}
