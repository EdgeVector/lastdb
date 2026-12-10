//! Author one publisher entry on this node's device stream.
//!
//! A publisher entry of a shared database this node owns (a grant, or a
//! decision on a proposal) goes through the database's store, which puts it in
//! its spool as the next entry of this device's stream, as it does a captured
//! write, with the signed-log rows that describe it (`personal::cited`) in the
//! same commit. A member's proposal goes through the replica's spool the same
//! way (`proposal`).

use std::sync::{Arc, Mutex, PoisonError};

use app_identity_crypto::SigningKey;
use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::{LocalEntry, SignedLocal};
use mutation_log::{
    entry_hash, AuthorCtx, DatabaseId, EntryHash, NodeKey, SignedEntry, StreamHead,
};

use super::chain_error::ChainError;
use crate::host::Host;

pub(crate) use crate::author_identity::AuthorIdentity;

/// A signed entry and the signed-log rows that commit with it.
type Signed = (SignedLocal, Vec<LogRow>);

/// A shared database this node owns, ready to sign: its store captures, and its
/// author knows the birth.
pub(super) struct OwnedTarget {
    pub(super) database_id: String,
    pub(super) store: Arc<FoldDB>,
    pub(super) identity: AuthorIdentity,
    /// Hash and order value of the birth, which every publisher entry cites.
    pub(super) birth: (EntryHash, u64),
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

/// Whether `admit` lets this node's key sign a publisher entry (a grant, a decision) in the
/// database `database_id`: an entry of this device's own stream. Asked the same way of
/// every database. A store with no author signs nothing, which `owned_target` answers.
pub(super) fn may_sign(host: &Host, database_id: &str) -> Result<(), ChainError> {
    let refused = crate::database_author::of(&host.home, database_id)
        .is_some_and(|author| !author.writes_directly());
    if refused {
        return Err(ChainError::Forbidden(
            "this node's key may not sign that entry in this database",
        ));
    }
    Ok(())
}

/// The database `database_id`, when this node can sign a publisher entry in it on this
/// device: `admit` lets its key (`may_sign`), its store captures, and its author knows the
/// birth. Any database of this node is asked the same way.
pub(super) fn owned_target(host: &Host, database_id: &str) -> Result<OwnedTarget, ChainError> {
    may_sign(host, database_id)?;
    let store = super::open_store(host, database_id).ok_or(ChainError::NotFound(
        "this database is not open on this node",
    ))?;
    let runtime = store.db_ops().native_runtime();
    if !runtime.captures_accepted() {
        return Err(ChainError::Conflict(
            "this database does not sign its writes on this node",
        ));
    }
    // Authority entries stay unsigned until the first snapshot is published.
    // The refusal is retryable; signing happens on a later call.
    if runtime.accepted_status().snapshot_required {
        return Err(ChainError::FirstSnapshotPending);
    }
    let author = crate::database_author::of(&host.home, database_id).ok_or(
        ChainError::Conflict("this database does not sign its writes on this node"),
    )?;
    let birth = author.birth().ok_or(ChainError::Conflict(
        "this database has no signed birth on this node",
    ))?;
    Ok(OwnedTarget {
        database_id: database_id.to_owned(),
        store,
        identity: identity_of(host)?,
        birth,
    })
}

/// Author a publisher entry on a shared database this node owns: the store puts
/// it in its spool as the next entry of this device's stream, in one commit with
/// its signed-log rows. The entry cites the birth and every entry in `cites`
/// (hash, order value), and its order value is above all of them. `declined`
/// holds the member proposals a `heads` entry declines.
pub(super) async fn author_publisher(
    target: &OwnedTarget,
    cites: &[(EntryHash, u64)],
    declined: &[SignedEntry],
    build: impl FnOnce(AuthorCtx) -> Result<SignedEntry, ChainError> + Send,
) -> Result<Authored, ChainError> {
    author_publisher_rows(target, cites, declined, build, |_| Ok(Vec::new())).await
}

pub(super) async fn author_publisher_rows(
    target: &OwnedTarget,
    cites: &[(EntryHash, u64)],
    declined: &[SignedEntry],
    build: impl FnOnce(AuthorCtx) -> Result<SignedEntry, ChainError> + Send,
    describe: impl FnOnce(&SignedEntry) -> Result<Vec<LogRow>, ChainError> + Send,
) -> Result<Authored, ChainError> {
    let database = DatabaseId::from_hex(&target.database_id)
        .map_err(|_| ChainError::Invalid("database id is not a 64-hex id"))?;
    let (birth_hash, birth_lamport) = target.birth;
    // The order value of the entry is above every entry it cites, so it is the
    // entry's lamport as the author helpers compute it.
    let at_least = cites
        .iter()
        .map(|(_, lamport)| *lamport)
        .chain(std::iter::once(birth_lamport))
        .max()
        .unwrap_or(0)
        .saturating_add(1);
    let cause: Mutex<Option<ChainError>> = Mutex::new(None);
    let built: Mutex<Option<SignedEntry>> = Mutex::new(None);
    let fail = |error: ChainError, detail: &str| {
        *cause.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
        detail.to_owned()
    };
    let identity = &target.identity;
    let sign = |previous: Option<&LocalEntry>, order: u64| -> Result<Signed, String> {
        let stream_head = head_of(previous)
            .map_err(|()| fail(ChainError::Unconfirmed, "a stream head has a bad hash"))?;
        let mut ctx = AuthorCtx {
            database_id: database,
            node_key: identity.node_key,
            device_id: identity.device_id,
            stream_head,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: order,
        };
        ctx.cite(birth_hash, birth_lamport);
        for (hash, lamport) in cites {
            ctx.cite(*hash, *lamport);
        }
        let entry = build(ctx).map_err(|error| fail(error, "entry build failed"))?;
        if entry.header().lamport != order {
            return Err(fail(
                ChainError::Unconfirmed,
                "the entry's order value is not the one the store gave",
            ));
        }
        let hash = entry_hash(&entry).map_err(|_| fail(ChainError::Unconfirmed, "no hash"))?;
        let bytes = serde_json::to_vec(&entry)
            .map_err(|_| fail(ChainError::Unconfirmed, "cannot encode a signed entry"))?;
        let mut rows = super::personal::cited::authored_rows(&entry, &hash, declined)
            .map_err(|detail| fail(ChainError::Unconfirmed, &detail))?;
        rows.extend(describe(&entry).map_err(|error| fail(error, "operation marker failed"))?);
        *built.lock().unwrap_or_else(PoisonError::into_inner) = Some(entry);
        let (entry, hash) = (bytes, hash.to_hex());
        Ok((SignedLocal { entry, hash }, rows))
    };
    // The engine's commit future is large; keep it off the caller's stack.
    let appended = Box::pin(target.store.mutation_manager().append_log_entry(
        "publisher",
        at_least,
        sign,
    ))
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
    super::wake::wake_retry_database(&target.database_id);
    Ok(Authored {
        entry_hash: entry_hash(&entry).map_err(|_| ChainError::Unconfirmed)?,
        writer_seq: entry.header().writer_seq,
    })
}

/// The stream head a store's previous entry gives.
pub(super) fn head_of(previous: Option<&LocalEntry>) -> Result<Option<StreamHead>, ()> {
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
