//! Author one signed entry on this node's device stream.
//!
//! A publisher entry of a shared database this node owns (a grant, or a
//! decision on a proposal) goes through the database's store, which puts it in
//! its spool as the next entry of this device's stream, as it does a captured
//! write, with the signed-log rows that describe it (`personal::cited`) in the
//! same commit. A member entry on a received database is accepted on a copy of the
//! history and appended to the authored log, which the member's upload sends.

use std::cell::Cell;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use app_identity_crypto::SigningKey;
use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::storage::disk_backup::accepted::{LocalEntry, SignedLocal};
use mutation_log::{
    entry_hash, stream_id_of, AcceptOutcome, AuthorCtx, DatabaseId, EntryHash, NodeKey,
    RejectReason, SignedEntry, StreamHead, StreamId, VerifiedHistory,
};

use super::chain_error::ChainError;
use super::history_store::{self, HistoryMap};
use crate::host::Host;

pub(crate) use crate::author_identity::AuthorIdentity;

/// A signed entry and the signed-log rows that commit with it.
type Signed = (SignedLocal, Vec<LogRow>);

/// Where an entry is authored.
pub(super) struct Target<'a> {
    pub(super) home: &'a Path,
    pub(super) database_id: &'a str,
    pub(super) identity: &'a AuthorIdentity,
}

/// The entry that was accepted.
pub(super) struct Authored {
    pub(super) entry_hash: EntryHash,
    pub(super) writer_seq: u64,
}

pub(crate) fn identity_of(host: &Host) -> Result<AuthorIdentity, ChainError> {
    let device_id = super::device::device_id(&host.home).map_err(|_| ChainError::Unconfirmed)?;
    Ok(AuthorIdentity {
        signing_key: SigningKey::from_bytes(&host.keypair.secret_key_bytes()),
        node_key: NodeKey::from_bytes(host.keypair.public_key_bytes()),
        device_id,
    })
}

/// Author a publisher entry on a shared database this node owns: the store puts
/// it in its spool as the next entry of this device's stream, in one commit with
/// its signed-log rows, and the entry is then taken into the history. `declined`
/// holds the member proposals a `heads` entry declines. Holds the database's
/// write lock.
pub(super) async fn author_publisher(
    host: &Host,
    target: &Target<'_>,
    declined: &[SignedEntry],
    build: impl FnOnce(AuthorCtx, &VerifiedHistory) -> Result<SignedEntry, ChainError> + Send,
) -> Result<Authored, ChainError> {
    let histories = super::histories_for(host);
    let lock = histories.write_lock(target.database_id);
    let _guard = lock.lock().await;
    Box::pin(author_publisher_locked(
        host, &histories, target, declined, build,
    ))
    .await
}

/// [`author_publisher`] for a caller that already holds the database's write lock.
pub(super) async fn author_publisher_locked(
    host: &Host,
    histories: &HistoryMap,
    target: &Target<'_>,
    declined: &[SignedEntry],
    build: impl FnOnce(AuthorCtx, &VerifiedHistory) -> Result<SignedEntry, ChainError> + Send,
) -> Result<Authored, ChainError> {
    let database = DatabaseId::from_hex(target.database_id)
        .map_err(|_| ChainError::Invalid("database id is not a 64-hex id"))?;
    let store = super::materialize::store_for(host, target.database_id).ok_or(
        ChainError::NotFound("this database is not open on this node"),
    )?;
    let runtime = store.db_ops().native_runtime();
    if !runtime.captures_accepted() {
        return Err(ChainError::Conflict(
            "this database does not sign its writes on this node",
        ));
    }
    // Every entry the store committed is in the history before the next one is built.
    super::owned_capture::fold_committed(histories, target.home, target.database_id, &runtime)
        .map_err(|error| unconfirmed(&error))?;
    let history = histories
        .snapshot(target.database_id)
        .map_err(|error| unconfirmed(&error))?;
    let own = publisher_stream(&history, target.identity)?;
    // The order value of the entry is above every entry it can cite, so it is the
    // entry's lamport as the author helpers compute it.
    let at_least = history.max_lamport().saturating_add(1);
    let cause: Mutex<Option<ChainError>> = Mutex::new(None);
    let built: Mutex<Option<SignedEntry>> = Mutex::new(None);
    let fail = |error: ChainError, detail: &str| {
        *cause.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
        detail.to_owned()
    };
    let sign = |previous: Option<&LocalEntry>, order: u64| -> Result<Signed, String> {
        let stream_head = head_of(previous)
            .map_err(|()| fail(ChainError::Unconfirmed, "a stream head has a bad hash"))?;
        // The history must end where the store's stream ends; otherwise a write
        // committed after the fold above and this entry would not follow it.
        if history.stream_head(&own) != stream_head {
            return Err(fail(
                ChainError::Unconfirmed,
                "the history is behind this device's stream",
            ));
        }
        let ctx = AuthorCtx {
            database_id: database,
            node_key: target.identity.node_key,
            device_id: target.identity.device_id,
            stream_head,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: order,
        };
        let entry = build(ctx, &history).map_err(|error| fail(error, "entry build failed"))?;
        if entry.header().lamport != order {
            return Err(fail(
                ChainError::Unconfirmed,
                "the entry's order value is not the one the store gave",
            ));
        }
        let hash = entry_hash(&entry).map_err(|_| fail(ChainError::Unconfirmed, "no hash"))?;
        let bytes = serde_json::to_vec(&entry)
            .map_err(|_| fail(ChainError::Unconfirmed, "cannot encode a signed entry"))?;
        // The rows a member replica keeps for this entry commit with it.
        let rows = super::personal::cited::authored_rows(&entry, &hash, declined)
            .map_err(|detail| fail(ChainError::Unconfirmed, &detail))?;
        *built.lock().unwrap_or_else(PoisonError::into_inner) = Some(entry);
        Ok((
            SignedLocal {
                entry: bytes,
                hash: hash.to_hex(),
            },
            rows,
        ))
    };
    // The engine's commit future is large; keep it off the caller's stack.
    let appended = Box::pin(
        store
            .mutation_manager()
            .append_log_entry("publisher", at_least, sign),
    )
    .await;
    if let Err(error) = appended {
        if let Some(cause) = cause.lock().unwrap_or_else(PoisonError::into_inner).take() {
            return Err(cause);
        }
        return Err(unconfirmed(&error.to_string()));
    }
    let entry = built
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .ok_or(ChainError::Unconfirmed)?;
    let authored = Authored {
        entry_hash: entry_hash(&entry).map_err(|_| ChainError::Unconfirmed)?,
        writer_seq: entry.header().writer_seq,
    };
    take_authored(histories, target, &entry);
    Ok(authored)
}

/// Take a committed entry into the history and wake the sender. The entry is
/// in the spool; when the history cannot take it now, the sender takes it from
/// the spool before it goes up.
fn take_authored(histories: &HistoryMap, target: &Target<'_>, entry: &SignedEntry) {
    if let Err(error) =
        super::owned_capture::fold_authored(histories, target.home, target.database_id, entry)
    {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            "an authored entry is in the spool but not yet in the history"
        );
    }
    super::wake::wake_loop();
}

/// This device's stream, once the history shows this node is the database's
/// publisher and the stream has nothing waiting for a dependency.
fn publisher_stream(
    history: &VerifiedHistory,
    identity: &AuthorIdentity,
) -> Result<StreamId, ChainError> {
    match history.owner() {
        None => {
            return Err(ChainError::Conflict(
                "this database has no signed birth on this node",
            ))
        }
        Some(owner) if owner != identity.node_key => {
            return Err(ChainError::Forbidden(
                "this node is not the publisher of this database",
            ))
        }
        Some(_) => {}
    }
    let own = VerifiedHistory::stream(identity.node_key, identity.device_id);
    if history.pending_on(&own) {
        tracing::warn!(
            target: "lastdbd::log_sync",
            "authored stream has entries waiting for a dependency"
        );
        return Err(ChainError::Unconfirmed);
    }
    Ok(own)
}

/// The stream head a store's previous entry gives.
fn head_of(previous: Option<&LocalEntry>) -> Result<Option<StreamHead>, ()> {
    previous
        .map(|held| {
            Ok(StreamHead {
                entry_hash: EntryHash::from_hex(&held.hash).map_err(|_| ())?,
                writer_seq: held.seq,
                lamport: held.order,
            })
        })
        .transpose()
}

fn unconfirmed(error: &str) -> ChainError {
    tracing::warn!(
        target: "lastdbd::log_sync",
        %error,
        "authored entry was not committed"
    );
    ChainError::Unconfirmed
}

/// Author a member entry on a history this node already holds. The entry is
/// accepted on a copy of the history, appended to the authored log in one atomic
/// batch, and the sync loop is woken, all under the history lock, so two callers
/// cannot take the same `writer_seq`.
pub(super) fn author_member(
    histories: &HistoryMap,
    target: &Target<'_>,
    build: impl FnOnce(AuthorCtx, &VerifiedHistory) -> Result<SignedEntry, ChainError>,
) -> Result<Authored, ChainError> {
    let database = DatabaseId::from_hex(target.database_id)
        .map_err(|_| ChainError::Invalid("database id is not a 64-hex id"))?;
    let result = histories
        .with_mut(target.database_id, |history| {
            let cause: Cell<Option<ChainError>> = Cell::new(None);
            let out: Cell<Option<Authored>> = Cell::new(None);
            history_store::commit_authored_batch(target.home, history, |next| {
                let mut batch = Vec::with_capacity(1);
                let entry = match build(base_ctx(next, database, target.identity), next) {
                    Ok(entry) => entry,
                    Err(err) => {
                        cause.set(Some(err));
                        return Err("entry build failed".into());
                    }
                };
                match stage_local(next, entry, &mut batch) {
                    Ok(authored) => {
                        out.set(Some(authored));
                        Ok(batch)
                    }
                    Err(err) => {
                        cause.set(Some(err));
                        Err("entry acceptance failed".into())
                    }
                }
            })
            .map_err(|error| {
                if let Some(err) = cause.take() {
                    return err;
                }
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %error,
                    "authored entry was not appended to the log"
                );
                ChainError::Unconfirmed
            })?;
            out.take().ok_or(ChainError::Unconfirmed)
        })
        .map_err(|_| ChainError::Unconfirmed)?;
    if result.is_ok() {
        super::wake::wake_loop();
    }
    result
}

fn base_ctx(
    history: &VerifiedHistory,
    database_id: DatabaseId,
    identity: &AuthorIdentity,
) -> AuthorCtx {
    let stream = VerifiedHistory::stream(identity.node_key, identity.device_id);
    AuthorCtx {
        database_id,
        node_key: identity.node_key,
        device_id: identity.device_id,
        stream_head: history.stream_head(&stream),
        seen_heads: Vec::new(),
        seen_lamports: Vec::new(),
        authored_at_ms: fold_db::clock::unix_millis(),
    }
}

fn stage_local(
    history: &mut VerifiedHistory,
    entry: SignedEntry,
    batch: &mut Vec<SignedEntry>,
) -> Result<Authored, ChainError> {
    if history.pending_on(&stream_id_of(&entry)) {
        tracing::warn!(
            target: "lastdbd::log_sync",
            "authored stream has entries waiting for a dependency"
        );
        return Err(ChainError::Unconfirmed);
    }
    let hash = entry_hash(&entry).map_err(|_| ChainError::Unconfirmed)?;
    let writer_seq = entry.header().writer_seq;
    match history.accept_entry(entry.clone()) {
        AcceptOutcome::Accept { .. } => {
            batch.push(entry);
            Ok(Authored {
                entry_hash: hash,
                writer_seq,
            })
        }
        AcceptOutcome::Pending { reason } => {
            tracing::warn!(target: "lastdbd::log_sync", ?reason, "authored entry is pending locally");
            Err(ChainError::Unconfirmed)
        }
        AcceptOutcome::Reject { reason } => Err(rejected(&reason)),
    }
}

fn rejected(reason: &RejectReason) -> ChainError {
    match reason {
        RejectReason::Unauthorized(message) => ChainError::Forbidden(message),
        RejectReason::StreamFrozen | RejectReason::Equivocation { .. } => {
            ChainError::Conflict("this device stream is frozen")
        }
        other => {
            tracing::warn!(target: "lastdbd::log_sync", reason = ?other, "authored entry was rejected locally");
            ChainError::Unconfirmed
        }
    }
}
