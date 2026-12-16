//! The owner API routes that act on the database their request names: shed, flush, cleanup,
//! storage, the delete ledger, retention and the alternate-key index.

use fold_db::access::AccessContext;
use lastdb_api::route::*;

use super::{admin_routes, alternate_index_route, error_reply, named, route_body, run, scoped};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::Matched;

/// Shed, flush, cleanup, native status, the delete ledger, retention, and the
/// alternate-key index. Each acts on the database its request names.
pub(super) async fn db_maintenance_route(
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
    db_storage_route(matched, req, ctx, host).await
}

/// The storage, delete ledger, retention and alternate key routes of the owner API.
async fn db_storage_route(
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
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
