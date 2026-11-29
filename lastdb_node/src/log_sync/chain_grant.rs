//! Publisher grants: signed `grant` entries on the owner's stream.
//!
//! The signed chain is the only authority. A grant decides whether a member
//! may propose and what the publisher accepts from it; it never lets a member
//! write. Grants only add: the grantee holds the strongest role among its
//! grants still in force, and a grant ends only when its `until_ms` passes.
//! There is no revoke and no early end.

use mutation_log::{author_grant, GrantBody, Grantee, Role};
use serde_json::{json, Value};

use super::chain_author::{self, Authored, Target};
use super::chain_error::{require_enrolled, ChainError};
use super::chain_read;
use crate::host::Host;

/// Append a publisher-signed grant for `grantee` at `role`, ending at `until_ms`
/// (exclusive) when given.
pub(crate) async fn grant(
    host: &Host,
    selector: &str,
    grantee: Grantee,
    role: Role,
    until_ms: Option<u64>,
) -> Result<Value, ChainError> {
    if grantee == Grantee::Any && role != Role::Read {
        return Err(ChainError::Invalid("public access can only be read"));
    }
    let entry = chain_read::owned_database(host, selector)?;
    require_enrolled(host, &entry.id)?;
    let identity = chain_author::identity_of(host)?;
    if grantee == Grantee::Member(identity.node_key) {
        return Err(ChainError::Invalid(
            "the publisher already holds every role",
        ));
    }
    let target = Target {
        home: &host.home,
        database_id: &entry.id,
        identity: &identity,
    };
    let body = GrantBody {
        grantee,
        role,
        until_ms,
    };
    let authored = chain_author::author_publisher(host, &target, |mut ctx, history| {
        if let Some((hash, lamport)) = history.birth_entry() {
            ctx.cite(hash, lamport);
        }
        if let Some(tip) = history.latest_grant() {
            ctx.cite(tip.entry_hash, tip.lamport);
        }
        if let Some((hash, lamport)) = history.latest_grant_for(grantee) {
            ctx.cite(hash, lamport);
        }
        author_grant(&ctx, &identity.signing_key, body).map_err(|_| ChainError::Unconfirmed)
    })
    .await?;
    Ok(ack(&entry.id, role, until_ms, &authored))
}

fn ack(database_id: &str, role: Role, until_ms: Option<u64>, authored: &Authored) -> Value {
    let mut reply = json!({
        "databaseId": database_id,
        "entryHash": authored.entry_hash.to_hex(),
        "writerSeq": authored.writer_seq,
        "role": role,
    });
    if let Some(end) = until_ms {
        reply["untilMs"] = json!(end);
    }
    reply
}

/// Milliseconds since the epoch by this node's clock.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
