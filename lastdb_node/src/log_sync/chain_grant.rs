//! Publisher grants: signed `grant` entries on the owner's stream.
//!
//! The signed chain is the only authority. A grant decides whether a member
//! may propose and what the publisher accepts from it; it never lets a member
//! write. Grants only add: the grantee holds the strongest role among its
//! grants still in force, and a grant counts until its grant end (`until_ms`).
//! A grant may carry renew-until (`renew_until_ms`): owner devices renew it one
//! grant period at a time while renew-until is ahead ([`super::chain_renewal`]).
//! Removing a member is a grant whose renew-until is now: renewal stops, and
//! access ends at the current grant end. There is no revoke and no early end.

use std::sync::{Mutex, PoisonError};

use mutation_log::{author_grant, GrantBody, GrantBook, Grantee, Role};
use serde_json::{json, Value};

use super::chain_author;
use super::chain_error::{require_enrolled, ChainError};
use super::chain_read;
use crate::host::Host;

/// The grant period when a request names none: 24 hours. The period is a default of
/// the grant call, not a field of the signed grant: a grant carries its end only.
pub(crate) const DEFAULT_PERIOD_MS: u64 = 24 * 60 * 60 * 1000;

/// What a grant request asks for.
pub(crate) struct GrantRequest {
    pub(crate) grantee: Grantee,
    pub(crate) role: Role,
    /// The grant end. `None`: one grant period after the entry is signed.
    pub(crate) until_ms: Option<u64>,
    /// The grant period. A grant end is at most one period ahead.
    pub(crate) period_ms: u64,
    /// Renew-until: owner devices renew the grant while this is ahead.
    pub(crate) renew_until_ms: Option<u64>,
}

/// Append a publisher-signed grant. Every grant has a grant end.
pub(crate) async fn grant(
    host: &Host,
    selector: &str,
    request: GrantRequest,
) -> Result<Value, ChainError> {
    if request.grantee == Grantee::Any && request.role != Role::Read {
        return Err(ChainError::Invalid("public access can only be read"));
    }
    Box::pin(author(
        host,
        selector,
        request.grantee,
        move |authored_at_ms, _| {
            Ok(GrantBody {
                grantee: request.grantee,
                role: request.role,
                until_ms: request
                    .until_ms
                    .unwrap_or_else(|| authored_at_ms.saturating_add(request.period_ms)),
                renew_until_ms: request.renew_until_ms,
            })
        },
    ))
    .await
}

/// Removing a member: a grant that copies the grantee's newest grant (its role
/// and grant end) with renew-until now. Renewal stops; the grant counts until
/// its end, which is at most one period away.
pub(crate) async fn remove_member(
    host: &Host,
    selector: &str,
    grantee: Grantee,
) -> Result<Value, ChainError> {
    Box::pin(author(
        host,
        selector,
        grantee,
        move |authored_at_ms, book| {
            let newest = book
                .newest()
                .into_iter()
                .find(|newest| newest.body.grantee == grantee)
                .ok_or(ChainError::NotFound("this grantee holds no grant"))?;
            Ok(newest.removal(authored_at_ms))
        },
    ))
    .await
}

/// Author one grant entry whose body `make` builds from the time it is signed and
/// the grant book the store's rows hold, and answer with its acknowledgement. The
/// acknowledgement names the grant's fields as the request and the signed entry do:
/// `until_ms`, `period_ms`, `renew_until_ms`.
pub(super) async fn author(
    host: &Host,
    selector: &str,
    grantee: Grantee,
    make: impl FnOnce(u64, &GrantBook) -> Result<GrantBody, ChainError> + Send,
) -> Result<Value, ChainError> {
    let id = chain_read::database_id(host, selector)?;
    // What this node's key may do is asked first, so a key that may not make a grant is told so.
    chain_author::may_sign(host, &id)?;
    require_enrolled(host, &id)?;
    let target = chain_author::owned_target(host, &id)?;
    if grantee == Grantee::Member(target.identity.node_key) {
        return Err(ChainError::Invalid(
            "the publisher already holds every role",
        ));
    }
    let book = super::personal::cited::grant_book(&target.store)
        .await
        .map_err(|_| ChainError::Unconfirmed)?;
    // A grant cites the latest grant, and the latest grant to the same grantee.
    let cites: Vec<_> = book
        .latest()
        .map(|tip| (tip.entry_hash, tip.lamport))
        .into_iter()
        .chain(book.latest_for(grantee))
        .collect();
    let policy = crate::database_author::of(&host.home, &id)
        .map(|author| author.policy())
        .unwrap_or_default();
    let signing_key = &target.identity.signing_key;
    let signed: Mutex<Option<(GrantBody, u64)>> = Mutex::new(None);
    let authored = chain_author::author_publisher(&target, &cites, &[], |ctx| {
        let body = make(ctx.authored_at_ms, &book)?;
        if !policy.is_publisher() && (body.grantee == Grantee::Any || body.role == Role::Submit) {
            return Err(ChainError::Invalid(
                "multi-writer databases grant read or write to named members",
            ));
        }
        *signed.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((body.clone(), ctx.authored_at_ms));
        author_grant(&ctx, signing_key, body).map_err(|_| ChainError::Unconfirmed)
    })
    .await?;
    let (body, authored_at_ms) = signed
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .ok_or(ChainError::Unconfirmed)?;
    let mut reply = json!({
        "databaseId": id,
        "entryHash": authored.entry_hash.to_hex(),
        "writerSeq": authored.writer_seq,
        "role": body.role,
        "until_ms": body.until_ms,
        "period_ms": body.until_ms.saturating_sub(authored_at_ms),
    });
    if let Some(renew_until_ms) = body.renew_until_ms {
        reply["renew_until_ms"] = json!(renew_until_ms);
    }
    Ok(reply)
}

/// Milliseconds since the epoch by this node's clock.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
