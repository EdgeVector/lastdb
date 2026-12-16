//! The routes under `/api/v2/databases/{database}/`: the schema and store routes of one database
//! of this node, and the same database scope for the handlers the app API's databases
//! action calls.

use std::future::Future;

use fold_db::access::AccessContext;
use lastdb_api::route::{
    DatabaseAppsDeclareSchemaRoute, DatabaseDropSchemaRoute, DatabaseSeedSystemSchemaRoute,
};
use lastdb_api::Error;

use super::app_api::Target;
use super::reply::{error_reply, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::Matched;
use crate::log_sync::WritePath;

/// A schema or store route on the database `selector` names. Every database of this node is
/// reached through the database selector shared by app calls.
pub(in crate::exec) async fn in_database(
    selector: &str,
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let schema_change = matched.is::<DatabaseSeedSystemSchemaRoute>()
        || matched.is::<DatabaseDropSchemaRoute>()
        || matched.is::<DatabaseAppsDeclareSchemaRoute>();
    let target = match prepare(selector, schema_change, host).await {
        Ok(target) => target,
        Err(error) => return error_reply(error),
    };
    host.with_database(
        target.id,
        target.store,
        super::store_route(matched, req, ctx, host),
    )
    .await
}

/// Run a handler of the database `selector` names, as [`in_database`] runs a route there.
/// `schema_change` is true for a schema declaration, seed or drop.
pub(in crate::exec) async fn within<T>(
    selector: &str,
    schema_change: bool,
    host: &Host,
    handler: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let target = prepare(selector, schema_change, host).await?;
    host.with_database(target.id, target.store, handler).await
}

async fn prepare(selector: &str, schema_change: bool, host: &Host) -> Result<Target, Error> {
    let target = super::app_api::target(Some(selector), host)?;
    if schema_change {
        if let Some(refusal) = schema_change_refusal(&target, host).await {
            return Err(Error::from(refusal));
        }
    }
    Ok(target)
}

/// A schema declaration, seed or drop is a write this node signs on its own stream. The
/// node asks what its key may do in the database, as the write call does, and refuses the
/// change where it may not write directly. A device that may, but whose store does not hold
/// the birth yet, waits for it: the store signs the change in its commit, and every entry
/// cites the birth.
async fn schema_change_refusal(target: &Target, host: &Host) -> Option<HostError> {
    if let Err(paused) = HostError::refuse_paused(host, &target.id).await {
        return Some(paused);
    }
    match crate::log_sync::write_path(host, &target.id, &target.store).await {
        Ok(WritePath::Direct) => {}
        Ok(WritePath::MemberDirect(_) | WritePath::Propose | WritePath::Neither) => {
            return Some(HostError::new(
                lastdb_api::ErrorCode::PermissionDenied,
                "this node's key may not change the schemas of this database",
            ));
        }
        Err(_) => {
            return Some(HostError::new(
                lastdb_api::ErrorCode::Busy,
                "the grants of this database are unavailable",
            ))
        }
    }
    crate::database_author::of(&host.home, &target.id)
        .is_some_and(|author| author.creation().is_none())
        .then(HostError::creation_pending)
}
