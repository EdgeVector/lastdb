//! Owner grants: signed `grant` entries on the owner's stream.
//!
//! The signed chain is the only authority. A `write` grant lets a member sign
//! direct entries on its own stream; a `submit` grant lets it send proposals
//! the owner decides. Grants only add: the grantee holds the strongest role
//! among its grants still in force, and a grant counts until its grant end
//! (`until_ms`). A grant may carry renew-until (`renew_until_ms`): owner devices
//! renew it one grant period at a time while renew-until is ahead
//! ([`super::chain_renewal`]). Removing a member is a grant whose renew-until
//! is now: renewal stops, and access ends at the current grant end. There is
//! no revoke and no early end. Direct Sync schedules a snapshot for that grant
//! end so the removed member cannot learn the next place once access is over.

use std::sync::{Mutex, PoisonError};

use lastdb_api::DatabasesGrantReply;
use mutation_log::{author_grant, GrantBody, GrantBook, Grantee, Role};

use super::chain_author;
use super::chain_error::{require_enrolled, ChainError};
use super::chain_read;
use crate::host::Host;

/// Serializes grant-book inspection and owner grant signing across `grant`,
/// `grant_operation::grant`, `remove_member`, and `chain_renewal::renew_owned`.
static SIGNING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(super) async fn lock_signing() -> tokio::sync::MutexGuard<'static, ()> {
    SIGNING.lock().await
}

/// The grant period when a request names none: 24 hours. The period is a default of
/// the grant call, not a field of the signed grant: a grant carries its end only.
pub(crate) const DEFAULT_PERIOD_MS: u64 = 24 * 60 * 60 * 1000;

/// What a grant request asks for. Its serialized bytes identify a retried grant
/// (`grant_operation`): the fields stay in name order, so the bytes of a request do not
/// change when a field moves; a new field changes every request hash.
#[derive(serde::Serialize)]
pub(crate) struct GrantRequest {
    pub(crate) grantee: Grantee,
    /// The grant period. A grant end is at most one period ahead.
    pub(crate) period_ms: u64,
    /// Renew-until: owner devices renew the grant while this is ahead.
    pub(crate) renew_until_ms: Option<u64>,
    pub(crate) role: Role,
    /// The grant end. `None`: one grant period after the entry is signed.
    pub(crate) until_ms: Option<u64>,
}

struct AuthorTarget<'a> {
    selector: &'a str,
    grantee: Grantee,
}

/// Append a owner-signed grant. Every grant has a grant end.
pub(crate) async fn grant(
    host: &Host,
    selector: &str,
    request: GrantRequest,
) -> Result<DatabasesGrantReply, ChainError> {
    let signing = lock_signing().await;
    grant_locked(host, selector, request, None, &signing).await
}

pub(super) async fn grant_locked(
    host: &Host,
    selector: &str,
    request: GrantRequest,
    marker: Option<super::grant_operation::Marker>,
    signing: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<DatabasesGrantReply, ChainError> {
    if request.grantee == Grantee::Any && request.role != Role::Read {
        return Err(ChainError::Invalid("public access can only be read"));
    }
    let target = AuthorTarget {
        selector,
        grantee: request.grantee,
    };
    Box::pin(author_optional_locked(
        host,
        target,
        move |time, _| {
            if let Some(until_ms) = request.until_ms {
                let min_until = if request.role == Role::Read {
                    time
                } else {
                    time.saturating_add(1)
                };
                if until_ms <= min_until {
                    return Err(ChainError::Invalid(
                        "until_ms must be after the database's current stream order",
                    ));
                }
            }
            Ok(Some(GrantBody {
                grantee: request.grantee,
                role: request.role,
                until_ms: request
                    .until_ms
                    .unwrap_or_else(|| time.saturating_add(request.period_ms)),
                renew_until_ms: request.renew_until_ms,
            }))
        },
        marker,
        signing,
    ))
    .await?
    .ok_or(ChainError::Unconfirmed)
}

/// Removing a member: a grant that copies the grantee's newest grant (its role
/// and grant end) with renew-until now. Renewal stops; the grant counts until
/// its end, which is at most one period away. Direct Sync then schedules a
/// snapshot for that grant end so the removed member cannot follow the next
/// place once access is over.
pub(crate) async fn remove_member(
    host: &Host,
    selector: &str,
    grantee: Grantee,
) -> Result<DatabasesGrantReply, ChainError> {
    let reply = Box::pin(author(host, selector, grantee, move |time, book| {
        let newest = book
            .newest()
            .into_iter()
            .find(|newest| newest.body.grantee == grantee)
            .ok_or(ChainError::NotFound("this grantee holds no grant"))?;
        Ok(newest.removal(time))
    }))
    .await?;
    if let Err(error) =
        super::cutoff_snapshot::schedule(&host.home, &reply.database, reply.until_ms)
    {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            database = %reply.database,
            "direct R2 member-cutoff snapshot was not scheduled"
        );
    }
    super::wake::wake_loop(&reply.database);
    Ok(reply)
}

/// Author one grant entry whose body `make` builds from the time it is signed and
/// the grant book the store's rows hold, and answer with its acknowledgement.
pub(super) async fn author(
    host: &Host,
    selector: &str,
    grantee: Grantee,
    make: impl FnOnce(u64, &GrantBook) -> Result<GrantBody, ChainError> + Send,
) -> Result<DatabasesGrantReply, ChainError> {
    author_optional(host, selector, grantee, move |at, book| {
        make(at, book).map(Some)
    })
    .await?
    .ok_or(ChainError::Unconfirmed)
}

/// Author a grant entry under the shared grant-signing lock when `make` returns `Ok(Some(_))`,
/// or skip signing cleanly when `make` observes that no entry is needed (`Ok(None)`).
pub(super) async fn author_optional(
    host: &Host,
    selector: &str,
    grantee: Grantee,
    make: impl FnOnce(u64, &GrantBook) -> Result<Option<GrantBody>, ChainError> + Send,
) -> Result<Option<DatabasesGrantReply>, ChainError> {
    let signing = lock_signing().await;
    let target = AuthorTarget { selector, grantee };
    author_optional_locked(host, target, make, None, &signing).await
}

async fn author_optional_locked(
    host: &Host,
    req: AuthorTarget<'_>,
    make: impl FnOnce(u64, &GrantBook) -> Result<Option<GrantBody>, ChainError> + Send,
    marker: Option<super::grant_operation::Marker>,
    _signing: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<Option<DatabasesGrantReply>, ChainError> {
    let id = chain_read::database_id(host, req.selector)?;
    // What this node's key may do is asked first, so a key that may not make a grant is told so.
    chain_author::may_sign(host, &id)?;
    require_enrolled(host, &id)?;
    let target = chain_author::owned_target(host, &id)?;
    if req.grantee == Grantee::Member(target.identity.signer) {
        return Err(ChainError::Invalid("the owner already holds every role"));
    }
    let book = super::personal::cited::grant_book(&target.store)
        .await
        .map_err(|_| ChainError::Unconfirmed)?;
    // A grant cites the latest grant, and the latest grant to the same grantee.
    let cites: Vec<_> = book
        .latest()
        .map(|tip| (tip.entry_id, tip.time))
        .into_iter()
        .chain(book.latest_for(req.grantee))
        .collect();
    let signing_key = &target.identity.signing_key;
    let signed: Mutex<Option<(GrantBody, u64)>> = Mutex::new(None);
    let skipped: Mutex<bool> = Mutex::new(false);
    let authored = chain_author::author_owner_rows(
        &target,
        &cites,
        &[],
        |ctx| {
            let Some(body) = make(ctx.time, &book)? else {
                *skipped.lock().unwrap_or_else(PoisonError::into_inner) = true;
                return Err(ChainError::Unconfirmed);
            };
            *signed.lock().unwrap_or_else(PoisonError::into_inner) = Some((body.clone(), ctx.time));
            author_grant(&ctx, signing_key, body).map_err(|_| ChainError::Unconfirmed)
        },
        |entry| {
            marker
                .as_ref()
                .map_or_else(|| Ok(Vec::new()), |m| m.rows(entry))
        },
    )
    .await;
    let authored = match authored {
        Ok(authored) => authored,
        Err(_) if skipped.into_inner().unwrap_or_else(PoisonError::into_inner) => return Ok(None),
        Err(error) => return Err(error),
    };
    let (body, time) = signed
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .ok_or(ChainError::Unconfirmed)?;
    let entry_id = authored.entry_id.to_hex();
    if let Err(error) =
        super::direct_r2::grant_publish::after_grant(host, &id, &body, &entry_id, &authored.frame)
            .await
    {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            database = %id,
            %entry_id,
            "direct R2 grant registration was not confirmed; the journal retries"
        );
    }
    Ok(Some(DatabasesGrantReply {
        database: id,
        entry_id,
        seq: authored.seq,
        role: chain_read::api_role(body.role),
        until_ms: body.until_ms,
        period_ms: body.until_ms.saturating_sub(time),
        renew_until_ms: body.renew_until_ms,
        status: None,
    }))
}

/// Milliseconds since the epoch by this node's clock.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
