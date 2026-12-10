//! Signed-log grant actions of the `databases` extension.
//!
//! These answer from the signed-log rows this node's store keeps for the
//! database. They do not call an owner route and they do not reach any member
//! service: grants exist only as publisher-signed `grant` entries.

use fold_db::access::AccessContext;
use lastdb_api::{DatabasesGrantReply, DatabasesReply};
use mutation_log::{Grantee, Hex32, Role};
use serde_json::{Map, Value};

use super::databases::{allow, database_id, required_string};
use super::{bad, ok};
use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsResponse;
use crate::log_sync::chain_error::ChainError;
use crate::log_sync::chain_grant;
use crate::log_sync::chain_read::{self, View};

const ACTIONS: [&str; 7] = [
    "grant",
    "remove_member",
    "grants",
    "heads",
    "relays",
    "bootstrap_relay",
    "publication_status",
];

/// The longest grant period: 366 days.
const MAX_PERIOD_MS: u64 = lastdb_api::limits::MAX_GRANT_PERIOD_MS;
/// The shortest grant period: one second.
const MIN_PERIOD_MS: u64 = lastdb_api::limits::MIN_GRANT_PERIOD_MS;

pub(super) fn handles(action: &str) -> bool {
    ACTIONS.contains(&action)
}

pub(super) async fn run(
    action: &str,
    body: &Map<String, Value>,
    req: &crate::lastdb_uds::uds_http::UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<UdsResponse, HostError> {
    let user_hash = ctx.user_id.clone();
    match action {
        "grant" => Ok(ok(&Box::pin(grant(
            body,
            host,
            user_hash,
            req.header("Idempotency-Key"),
        ))
        .await?)),
        "remove_member" => Ok(ok(&Box::pin(remove_member(body, host, user_hash)).await?)),
        "grants" => Ok(ok(&read(body, host, View::Grants, user_hash).await?)),
        "heads" => Ok(ok(&read(body, host, View::Heads, user_hash).await?)),
        "publication_status" => {
            allow(body, &["database", "entry_hash", "writer_seq"])?;
            let selector = database_id(body, host)?;
            let seq = body
                .get("writer_seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| bad("writer_seq must be positive"))?;
            let reply = crate::log_sync::publication::status(
                host,
                &selector,
                required_string(body, "entry_hash")?,
                seq,
                user_hash,
            )
            .await
            .map_err(|error| refuse(&error))?;
            Ok(ok(&reply))
        }
        "relays" => Ok(ok(&read(body, host, View::Relays, user_hash).await?)),
        _ => Ok(ok(&read(body, host, View::BootstrapRelay, user_hash).await?)),
    }
}

async fn grant(
    body: &Map<String, Value>,
    host: &Host,
    user_hash: String,
    operation: Option<&str>,
) -> Result<DatabasesGrantReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    allow(
        body,
        &[
            "database",
            "grantee",
            "role",
            "until_ms",
            "period_ms",
            "renew_until_ms",
        ],
    )?;
    let selector = database_id(body, host)?;
    let grantee = grantee(body)?;
    let role = match required_string(body, "role")? {
        "read" => Role::Read,
        "submit" => Role::Submit,
        "write" => Role::Write,
        _ => return Err(bad("role must be read, submit, or write")),
    };
    let now = chain_grant::now_ms();
    let period_ms = millis(body, "period_ms")?.unwrap_or(chain_grant::DEFAULT_PERIOD_MS);
    if !(MIN_PERIOD_MS..=MAX_PERIOD_MS).contains(&period_ms) {
        return Err(bad("period_ms must be from 1 second to 366 days"));
    }
    // Every grant has a grant end, at most one period ahead. Without until_ms it
    // is one period after the entry is signed.
    let until_ms = millis(body, "until_ms")?;
    if operation.is_none() && until_ms.is_some_and(|end| end <= now) {
        return Err(bad("until_ms must be in the future"));
    }
    if operation.is_none() && until_ms.is_some_and(|end| end > now.saturating_add(period_ms)) {
        return Err(bad("until_ms must be at most one grant period ahead"));
    }
    let renew_until_ms = millis(body, "renew_until_ms")?;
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
        Box::pin(chain_grant::grant(host, &selector, request, user_hash)).await
    };
    result.map_err(|error| refuse(&error))
}

/// Removing a member: renewal stops, and access ends at the current grant end.
async fn remove_member(
    body: &Map<String, Value>,
    host: &Host,
    user_hash: String,
) -> Result<DatabasesGrantReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    allow(body, &["database", "grantee"])?;
    let selector = database_id(body, host)?;
    let grantee = grantee(body)?;
    Box::pin(chain_grant::remove_member(
        host, &selector, grantee, user_hash,
    ))
    .await
    .map_err(|error| refuse(&error))
}

/// An optional field in milliseconds since the epoch.
fn millis(body: &Map<String, Value>, field: &'static str) -> Result<Option<u64>, HostError> {
    match body.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or_else(|| {
            bad(match field {
                "until_ms" => "until_ms must be milliseconds since the epoch",
                "renew_until_ms" => "renew_until_ms must be milliseconds since the epoch",
                _ => "period_ms must be a number of milliseconds",
            })
        }),
    }
}

async fn read(
    body: &Map<String, Value>,
    host: &Host,
    view: View,
    user_hash: String,
) -> Result<DatabasesReply, HostError> {
    allow(body, &["database"])?;
    let selector = database_id(body, host)?;
    if let Ok(id) = host.database_id(&selector) {
        if let Some(Ok(database)) = host.databases.find(&id) {
            if database.note_read() {
                crate::log_sync::wake_for_read();
            }
        }
    }
    chain_read::read(host, &selector, view, user_hash)
        .await
        .map_err(|error| refuse(&error))
}

fn grantee(body: &Map<String, Value>) -> Result<Grantee, HostError> {
    match required_string(body, "grantee")? {
        "any" => Ok(Grantee::Any),
        key => Hex32::from_hex(key)
            .map(Grantee::Member)
            .map_err(|_| bad("grantee must be 64 lowercase hex characters or any")),
    }
}

fn refuse(error: &ChainError) -> HostError {
    let reply = error.reply();
    let mut refusal = HostError::new(reply.status, reply.message);
    if let Some(code) = reply.code {
        refusal = refusal.with_code(code);
    }
    if reply.retry {
        let seconds = reply
            .retry_after
            .unwrap_or(crate::exec::database_share::RETRY_AFTER_SECS);
        refusal = refusal.with_retry_after(seconds);
    }
    refusal
}
