//! The write gate of a database that waits for a newer LastDB.
//!
//! A database holds a change of its owner that this build does not understand
//! (`log_sync::personal::hold`). Until a newer LastDB reads it, this device signs nothing in
//! that database: no record write, no proposal, no grant, no decision. A change signed here
//! would be ordered after one this build could not read. Reads go on, and what the spool
//! already holds is still sent.
//!
//! Nothing on disk marks the database. The sync code derives the wait from the kept frames
//! when the node starts and again each turn, and tells the author here. The author keeps
//! the answer in memory only: a newer build derives no wait and signs again, with no command.

use std::sync::{Mutex, PoisonError};

use super::DatabaseAuthor;

/// What the last derivation found.
#[derive(Clone, Default)]
enum Derived {
    /// Nothing derived it yet in this process.
    #[default]
    NotYet,
    /// The database does not wait.
    Clear,
    /// The database waits: what it waits at and why, as one clause
    /// (`log_sync::personal::hold`).
    Paused(String),
}

/// The answer of the last derivation, in memory only.
#[derive(Default)]
pub(super) struct Pause(Mutex<Derived>);

/// What a refused write is told. `what` names what the database waits at and, when its frame
/// says one, the LastDB version it needs beside this one. The status line of `lastdb status`
/// says the same.
pub(crate) fn refusal(what: &str) -> String {
    format!(
        "Upgrade LastDB: this database is paused at {what}. Reads continue; writes are refused until LastDB is upgraded."
    )
}

impl DatabaseAuthor {
    /// Record what the sync code just derived: `Some` says what this build does not
    /// understand on a stream that holds the whole database and why, `None` says nothing waits.
    pub(crate) fn set_paused(&self, unknown: Option<String>) {
        *self.pause.0.lock().unwrap_or_else(PoisonError::into_inner) =
            unknown.map_or(Derived::Clear, Derived::Paused);
    }

    fn derived(&self) -> Derived {
        self.pause
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether this process derived the wait of the database yet.
    pub(crate) fn pause_derived(&self) -> bool {
        !matches!(self.derived(), Derived::NotYet)
    }

    /// What this build does not understand, while the database waits for a newer LastDB.
    pub(crate) fn paused_at(&self) -> Option<String> {
        match self.derived() {
            Derived::Paused(unknown) => Some(unknown),
            Derived::NotYet | Derived::Clear => None,
        }
    }

    /// The refusal of a write while the database waits for a newer LastDB.
    pub(crate) fn refuse_paused(&self) -> Result<(), String> {
        match self.paused_at() {
            Some(unknown) => Err(refusal(&unknown)),
            None => Ok(()),
        }
    }
}

/// Proof builds only: true once the proof asked this process to sign its record writes as a
/// newer LastDB would (`log_sync::proof_future`).
#[cfg(feature = "proof-future-label")]
static PROOF_NEEDS_RAISED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Proof builds only: sign every later record write of this process as one that needs this build.
#[cfg(feature = "proof-future-label")]
pub(crate) fn proof_raise_needs() {
    PROOF_NEEDS_RAISED.store(true, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(feature = "proof-future-label")]
pub(super) fn proof_needs_raised() -> bool {
    PROOF_NEEDS_RAISED.load(std::sync::atomic::Ordering::Relaxed)
}
