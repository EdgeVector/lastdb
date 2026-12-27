//! Signed-log grant actions of the `databases` extension.
//!
//! These answer from the signed-log rows this node's store keeps for the
//! database. They do not call an owner route and they do not reach any member
//! service: grants exist only as publisher-signed `grant` entries.

use fold_db::access::AccessContext;
use lastdb_api::{
    DatabaseSelector, DatabasesGrantReply, DatabasesGrantRequest, DatabasesRemoveMemberRequest,
    DatabasesReply, DatabasesRequest, GranteeSelector,
};
use mutation_log::{Grantee, Hex32, Role};

use super::databases::database_id;
use super::{bad, ok};
use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::chain_error::ChainError;
use crate::log_sync::chain_grant;
use crate::log_sync::chain_read::{self, View};

/// The longest grant period: 366 days.
const MAX_PERIOD_MS: u64 = lastdb_api::limits::MAX_GRANT_PERIOD_MS;
/// The shortest grant period: one second.
const MIN_PERIOD_MS: u64 = lastdb_api::limits::MIN_GRANT_PERIOD_MS;

/// Serve one signed-log action. Any other action is not one of these.
pub(super) async fn run(
    request: DatabasesRequest,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<UdsResponse, HostError> {
    let user_hash = ctx.user_id.clone();
    match request {
        DatabasesRequest::Grant(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            Box::pin(grant(
                request,
                host,
                user_hash,
                req.header(lastdb_api::limits::headers::IDEMPOTENCY_KEY),
            ))
            .await?,
        )),
        DatabasesRequest::RemoveMember(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            Box::pin(remove_member(request, host)).await?,
        )),
        DatabasesRequest::Grants(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            read(request.database.as_ref(), host, View::Grants).await?,
        )),
        DatabasesRequest::Heads(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            read(request.database.as_ref(), host, View::Heads).await?,
        )),
        DatabasesRequest::Relays(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            read(request.database.as_ref(), host, View::Relays).await?,
        )),
        DatabasesRequest::BootstrapRelay(request) => Ok(ok::<lastdb_api::route::DatabasesRoute>(
            read(request.database.as_ref(), host, View::BootstrapRelay).await?,
        )),
        DatabasesRequest::PublicationStatus(request) => {
            let selector = database_id(request.database.as_ref(), host)?;
            let reply = crate::log_sync::publication::status(
                host,
                &selector,
                &request.entry_id,
                request.seq,
            )
            .await
            .map_err(|error| refuse(&error))?;
            Ok(ok::<lastdb_api::route::DatabasesRoute>(reply))
        }
        other => Err(HostError::internal(format!(
            "the action {} is not a signed-log action",
            other.tag()
        ))),
    }
}

async fn grant(
    request: DatabasesGrantRequest,
    host: &Host,
    user_hash: String,
    operation: Option<&str>,
) -> Result<DatabasesGrantReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    let selector = database_id(request.database.as_ref(), host)?;
    host.require_grant_api(&selector).map_err(|error| {
        let (code, message) = error.code();
        HostError::new(code, message)
    })?;
    let grantee = grantee(&request.grantee)?;
    let role = match request.role {
        lastdb_api::Role::Read => Role::Read,
        lastdb_api::Role::Submit => Role::Submit,
        lastdb_api::Role::Write => Role::Write,
        lastdb_api::Role::Unknown => {
            return Err(HostError::new(
                lastdb_api::ErrorCode::UnknownFields,
                "unknown role: the role is read, submit or write",
            ))
        }
    };
    let now = chain_grant::now_ms();
    let period_ms = request.period_ms.unwrap_or(chain_grant::DEFAULT_PERIOD_MS);
    if !(MIN_PERIOD_MS..=MAX_PERIOD_MS).contains(&period_ms) {
        return Err(bad("period_ms must be from 1 second to 366 days"));
    }
    // Every grant has a grant end, at most one period ahead. Without until_ms it
    // is one period after the entry is signed.
    let until_ms = request.until_ms;
    if operation.is_none() && until_ms.is_some_and(|end| end <= now) {
        return Err(bad("until_ms must be in the future"));
    }
    if operation.is_none() && until_ms.is_some_and(|end| end > now.saturating_add(period_ms)) {
        return Err(bad("until_ms must be at most one grant period ahead"));
    }
    let renew_until_ms = request.renew_until_ms;
    if operation.is_none() && renew_until_ms.is_some_and(|end| end <= now) {
        return Err(bad(
            "renew_until_ms must be in the future; remove_member stops renewal",
        ));
    }
    let request = chain_grant::GrantRequest {
        grantee,
        role,
        until_ms,
        period_ms,
        renew_until_ms,
    };
    let result = if let Some(operation) = operation {
        let app = crate::exec::calling_app::active_app();
        Box::pin(crate::log_sync::grant_operation::grant(
            host,
            &selector,
            request,
            user_hash,
            operation,
            app.as_ref().map(|a| a.app.as_str()),
        ))
        .await
    } else {
        Box::pin(chain_grant::grant(host, &selector, request)).await
    };
    result.map_err(|error| refuse(&error))
}

/// Removing a member: renewal stops, and access ends at the current grant end.
async fn remove_member(
    request: DatabasesRemoveMemberRequest,
    host: &Host,
) -> Result<DatabasesGrantReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    let selector = database_id(request.database.as_ref(), host)?;
    host.require_grant_api(&selector).map_err(|error| {
        let (code, message) = error.code();
        HostError::new(code, message)
    })?;
    let grantee = grantee(&request.grantee)?;
    Box::pin(chain_grant::remove_member(host, &selector, grantee))
        .await
        .map_err(|error| refuse(&error))
}

async fn read(
    database: Option<&DatabaseSelector>,
    host: &Host,
    view: View,
) -> Result<DatabasesReply, HostError> {
    let selector = database_id(database, host)?;
    if let Ok(id) = host.database_id(&selector) {
        if let Some(Ok(database)) = host.databases.find(&id) {
            if database.note_read() {
                crate::log_sync::wake_for_read();
            }
        }
    }
    chain_read::read(host, &selector, view)
        .await
        .map_err(|error| refuse(&error))
}

fn grantee(grantee: &GranteeSelector) -> Result<Grantee, HostError> {
    match grantee {
        GranteeSelector::Any => Ok(Grantee::Any),
        GranteeSelector::Member(key) => Hex32::from_hex(key)
            .map(Grantee::Member)
            .map_err(|_| bad("grantee must be 64 lowercase hex characters or any")),
    }
}

fn refuse(error: &ChainError) -> HostError {
    let reply = error.reply();
    let refusal = HostError::new(reply.code, reply.message);
    match reply.retry_after {
        Some(seconds) => refusal.with_retry_after(seconds),
        None => refusal,
    }
}
