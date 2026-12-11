//! The routes under `/api/databases/{database}/`: the schema and store routes of one database
//! of this node, and the owner calls the app API's databases action makes.

use fold_db::access::AccessContext;
use lastdb_api::route::{
    DatabaseAppsDeclareSchemaRoute, DatabaseDropSchemaRoute, DatabaseSeedSystemSchemaRoute,
};
use lastdb_api::Error;

use super::app_api::Target;
use super::reply::{error_reply, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::uds_router::{self, Matched, Routed};
use crate::log_sync::WritePath;

/// Run one owner route for the app API's databases action. The reply is the route's contract
/// reply, or its error envelope.
pub(in crate::exec) async fn execute_database_request(
    req: &mut UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match uds_router::route(req) {
        Routed::Route(matched) => super::node_route(&matched, req, ctx, host).await,
        Routed::MethodNotAllowed { allow } => uds_router::method_not_allowed_response(&allow),
        Routed::NotFound => uds_router::not_found_response(),
    }
}

/// A schema or store route on the database `selector` names. Every database of this node is
/// reached through the one selector of the `/v1` calls.
pub(in crate::exec) async fn in_database(
    selector: &str,
    matched: &Matched,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let target = match super::app_api::target(Some(selector), host) {
        Ok(target) => target,
        Err(error) => return error_reply(Error::from(error)),
    };
    if let Some(refusal) = schema_change_refusal(matched, &target, host).await {
        return error_reply(Error::from(refusal));
    }
    host.with_database(
        target.id,
        target.store,
        super::store_route(matched, req, ctx, host),
    )
    .await
}

/// A schema declaration, seed or drop is a write this node signs on its own stream. The
/// node asks what its key may do in the database, as the write call does, and refuses the
/// change where it may not write directly. A device that may, but whose store does not hold
/// the birth yet, waits for it: the store signs the change in its commit, and every entry
/// cites the birth.
async fn schema_change_refusal(
    matched: &Matched,
    target: &Target,
    host: &Host,
) -> Option<HostError> {
    let schema_change = matched.is::<DatabaseSeedSystemSchemaRoute>()
        || matched.is::<DatabaseDropSchemaRoute>()
        || matched.is::<DatabaseAppsDeclareSchemaRoute>();
    if !schema_change {
        return None;
    }
    match crate::log_sync::write_path(host, &target.id, &target.store).await {
        Ok(WritePath::Direct) => {}
        Ok(WritePath::MemberDirect(_) | WritePath::Propose | WritePath::Neither) => {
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
