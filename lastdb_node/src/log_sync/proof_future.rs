//! Proof builds only: sign one entry of the label that only a proof build knows.
//!
//! This module is compiled with the `proof-future-label` feature and with no other build. No
//! release is built with that feature, so no release holds this code or knows the label. The
//! proof of pause and resume (`scripts/operations/pause_resume_proof.py`) runs one node of a
//! proof build beside nodes of the normal build: the proof build signs an entry the normal
//! build does not understand, as a newer LastDB would.
//!
//! The proof asks by writing the file `log-sync/<database id>/proof-future-entry` in the home.
//! The next sync turn of that database signs one entry of that label on this device's
//! stream, before its send step, removes the file and writes
//! `proof-future-entry.done` with the sequence number and the id of the entry.
//!
//! A proof build is also one minor version above the same source built without the feature
//! (`mutation_log::THIS_BUILD`). When the file `log-sync/<database id>/proof-raise-needs` is in
//! the home, the next sync turn makes this process sign every later record write (`log.data`,
//! a label every build knows) as one that needs this build's version, and writes
//! `proof-raise-needs.done` with that version: a change of a known label that an older LastDB
//! must wait at. It stays so until the process ends.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use super::chain_author::{self, Authored};
use super::chain_error::ChainError;
use crate::host::Host;

const ASK: &str = "proof-future-entry";
const DONE: &str = "proof-future-entry.done";
const RAISE: &str = "proof-raise-needs";
const RAISED: &str = "proof-raise-needs.done";

/// True once the proof asked this process to sign its record writes as a newer LastDB would.
static NEEDS_RAISED: AtomicBool = AtomicBool::new(false);

/// Whether a record write of this process is signed as one that needs this build's version.
pub(crate) fn needs_raised() -> bool {
    NEEDS_RAISED.load(Ordering::Relaxed)
}

fn folder(host: &Host, database_id: &str) -> PathBuf {
    host.home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
}

/// Sign the entry when the proof asked for one in this database.
pub(super) async fn author_if_asked(host: &Host, database_id: &str) {
    let folder = folder(host, database_id);
    if folder.join(RAISE).is_file() && !folder.join(RAISED).is_file() {
        NEEDS_RAISED.store(true, Ordering::Relaxed);
        // A version: no character of it needs a JSON escape.
        let said = format!("{{\"needs\":\"{}\"}}", mutation_log::THIS_BUILD);
        let _ = std::fs::write(folder.join(RAISED), said);
        tracing::info!(
            target: "lastdbd::log_sync",
            id = %database_id,
            "proof build: every later record write is signed as one that needs this build"
        );
    }
    let ask = folder.join(ASK);
    if !ask.is_file() {
        return;
    }
    match author(host, database_id).await {
        Ok(authored) => {
            // Hex and a label: no character of them needs a JSON escape.
            let said = format!(
                "{{\"writer_seq\":{},\"entry_hash\":\"{}\",\"label\":\"{}\"}}",
                authored.writer_seq,
                authored.entry_hash.to_hex(),
                mutation_log::label::LOG_PROOF_FUTURE,
            );
            let _ = std::fs::write(folder.join(DONE), said);
            let _ = std::fs::remove_file(&ask);
            tracing::info!(
                target: "lastdbd::log_sync",
                id = %database_id,
                seq = authored.writer_seq,
                "proof build: signed one entry of the extra label"
            );
        }
        Err(error) => {
            tracing::warn!(
                target: "lastdbd::log_sync",
                id = %database_id,
                ?error,
                "proof build: the entry of the extra label was not signed; the next turn tries again"
            );
        }
    }
}

async fn author(host: &Host, database_id: &str) -> Result<Authored, ChainError> {
    // Not `owned_target`: that one asks whether this key is the owner. A member with a write
    // grant signs this entry on its own stream too, and the relay decides whether it takes it.
    let store = super::open_store(host, database_id).ok_or(ChainError::NotFound(
        "this database is not open on this node",
    ))?;
    let birth = crate::database_author::of(&host.home, database_id)
        .and_then(|author| author.birth())
        .ok_or(ChainError::Conflict(
            "this database has no signed birth on this node",
        ))?;
    let target = chain_author::OwnedTarget {
        database_id: database_id.to_owned(),
        store,
        identity: chain_author::identity_of(host)?,
        birth,
    };
    let key = &target.identity.signing_key;
    chain_author::author_publisher(&target, &[], &[], |ctx| {
        mutation_log::author_proof_future(&ctx, key, b"a change of a newer LastDB".to_vec())
            .map_err(|_| ChainError::Unconfirmed)
    })
    .await
}
