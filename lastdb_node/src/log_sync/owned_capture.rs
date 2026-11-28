//! Keep the signed history of a shared database this node owns up with its store.
//!
//! The store of a shared database captures every write: the commit seals it and
//! signs it as the next entry of this device's stream (`crate::database_author`),
//! and the sender sends the spool (`personal::send_owned`). The history in memory
//! (`history_store`) still has to hold those entries, because grants, leases,
//! proposals and the materialization of other streams read it. This module takes
//! the entries into it:
//!
//! - after a commit, from the bytes the author kept when it signed them, up to
//!   the sequence the store committed. Nothing reads the spool for this.
//! - before the sender sends a batch, from the entries it read for the upload.
//!   That covers an entry whose commit the node did not see end, such as one from
//!   before a restart. The sender reads the spool once, for the upload.
//!
//! The entries also go into `authored.json`, as a cache from which a restart
//! rebuilds the history. The spool is the record the relay receives.
//!
//! The birth of a database this device minted is signed on a stream of its own
//! and taken into the history before the first entry. A second device of the
//! owner pulls the birth from the relay, and its author learns it here.

use std::path::Path;

use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::{stream_id_of, AcceptOutcome, SignedEntry, VerifiedHistory};

use super::history_store::{self, HistoryMap};
use crate::database_author::{self, DatabaseAuthor};
use crate::host::Host;

/// Take the entries the store committed since the last call into the history.
/// A database that does not capture its writes is left alone.
pub(super) fn fold_committed(
    histories: &HistoryMap,
    home: &Path,
    database_id: &str,
    runtime: &PackRuntime,
) -> Result<(), String> {
    let Some(author) = database_author::owned(home, database_id) else {
        return Ok(());
    };
    let through = runtime.accepted_status().head;
    let mut entries = Vec::new();
    for (_, bytes) in author.take_signed(through) {
        let entry: SignedEntry = serde_json::from_slice(&bytes)
            .map_err(|_| "a signed entry of this database does not decode".to_owned())?;
        entries.push(entry);
    }
    fold(histories, home, database_id, &author, &entries)
}

/// [`fold_committed`] for the store the host holds for `database_id`.
pub(crate) fn fold_committed_for(host: &Host, database_id: &str) -> Result<(), String> {
    let Some(store) = super::materialize::store_for(host, database_id) else {
        return Ok(());
    };
    fold_committed(
        &super::histories_for(host),
        &host.home,
        database_id,
        &store.db_ops().native_runtime(),
    )
}

/// Take the entries the sender read from the spool into the history, before
/// they go to the relay.
pub(super) fn fold_sent(
    host: &Host,
    database_id: &str,
    entries: &[SignedEntry],
) -> Result<(), String> {
    let author = database_author::owned(&host.home, database_id)
        .ok_or_else(|| "this shared database is not open on this node".to_owned())?;
    fold(
        &super::histories_for(host),
        &host.home,
        database_id,
        &author,
        entries,
    )
}

/// Take one entry the node signed through the store into the history.
pub(super) fn fold_authored(
    histories: &HistoryMap,
    home: &Path,
    database_id: &str,
    entry: &SignedEntry,
) -> Result<(), String> {
    let author = database_author::owned(home, database_id)
        .ok_or_else(|| "this shared database is not open on this node".to_owned())?;
    fold(
        histories,
        home,
        database_id,
        &author,
        std::slice::from_ref(entry),
    )
}

/// Keep `uploaded.json` beside the `authored.json` cache: how many of its
/// entries the relay acknowledged. The relay acknowledged the spool through
/// `acked`; the birth of a database this device minted went up with the first
/// batch. The sender does not read the count; status tools and proofs do.
pub(super) fn note_uploaded(host: &Host, database_id: &str, acked: u64) -> Result<(), String> {
    let Some(author) = database_author::owned(&host.home, database_id) else {
        return Ok(());
    };
    let birth = usize::from(acked > 0 && author.birth_entry().is_some());
    let acked = usize::try_from(acked).map_err(|_| "the spool position is too large")?;
    let held = history_store::pending(&host.home, database_id, 0)?.log_len;
    let through = acked.saturating_add(birth).min(held);
    if history_store::load_uploaded(&host.home, database_id)? == through {
        return Ok(());
    }
    history_store::store_uploaded(&host.home, database_id, through)
}

/// True when the author of the database can sign: it knows the birth.
pub(crate) fn can_sign(host: &Host, database_id: &str) -> bool {
    database_author::owned(&host.home, database_id).is_some_and(|author| author.birth().is_some())
}

/// True when `store` is a shared database this node owns whose author cannot
/// sign yet: it was registered by id and the birth has not reached it. Such a
/// database stays local, as before capture: a schema declaration is stored
/// without an entry (see `schema_declare`), and a record write is refused.
pub(crate) fn unborn_store(
    host: &Host,
    store: &std::sync::Arc<fold_db::fold_db_core::FoldDB>,
) -> bool {
    crate::host::owned::registered_databases(&host.home)
        .iter()
        .filter(|database| database.kind == "shareable")
        .any(|database| {
            super::materialize::store_for(host, &database.id)
                .is_some_and(|held| std::sync::Arc::ptr_eq(&held, store))
                && !can_sign(host, &database.id)
        })
}

/// Accept the birth (when this device minted the database and the history has
/// none), then each entry past the stream's head, on a copy of the history.
/// The new entries go into `authored.json` and the copy replaces the history;
/// a refusal leaves both as they were.
fn fold(
    histories: &HistoryMap,
    home: &Path,
    database_id: &str,
    author: &DatabaseAuthor,
    entries: &[SignedEntry],
) -> Result<(), String> {
    histories.with_mut(database_id, |history| {
        history_store::commit_authored_batch(home, history, |next| {
            let mut fresh = Vec::new();
            if next.owner().is_none() {
                if let Some(birth) = author.birth_entry() {
                    accept(next, birth.clone())?;
                    fresh.push(birth.clone());
                }
            }
            bind_birth(next, author);
            for entry in entries {
                let held = next
                    .stream_head(&stream_id_of(entry))
                    .map_or(0, |head| head.writer_seq);
                if entry.header().writer_seq <= held {
                    continue;
                }
                accept(next, entry.clone())?;
                fresh.push(entry.clone());
            }
            Ok(fresh)
        })
    })?
}

/// A second device of the owner signs once the history holds the birth of this
/// node. A birth of another owner is never bound.
fn bind_birth(history: &VerifiedHistory, author: &DatabaseAuthor) {
    if author.birth().is_some() || history.owner() != Some(author.node_key()) {
        return;
    }
    if let Some((hash, order)) = history.birth_entry() {
        author.bind_birth(hash, order);
    }
}

fn accept(history: &mut VerifiedHistory, entry: SignedEntry) -> Result<(), String> {
    match history.accept_entry(entry) {
        AcceptOutcome::Accept { .. } => Ok(()),
        AcceptOutcome::Pending { reason } => Err(format!(
            "an entry this device signed waits for a dependency in the history: {reason:?}"
        )),
        AcceptOutcome::Reject { reason } => Err(format!(
            "an entry this device signed is refused by the history: {reason:?}"
        )),
    }
}
