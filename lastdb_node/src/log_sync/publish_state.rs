//! In-memory publish report for one received database.
//!
//! `pending` is the count of signed log entries past the upload cursor once a
//! path in this process reads the log and records it. The database list reads that
//! record and does not open a store. `pending` is absent until this process
//! has read the log, including after a restart. `last_attempt` lives only
//! in this process and is empty again after a restart.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use lastdb_api::{
    DatabasesPublish, DatabasesPublishAttempt, PublishFailure, PublishOutcome, PublishStatus,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum StatusKind {
    Http(u16),
    Missing,
    Reason(PublishFailure),
}

#[derive(Clone)]
struct Attempt {
    at_ms: u64,
    outcome: PublishOutcome,
    status: StatusKind,
}

/// How long a member waits after the relay refused its uploads, unless the
/// grants change first.
const HOLD_MS: u64 = 30_000;

/// Uploads of one database that the relay refused, and when to try again.
struct Hold {
    until_ms: u64,
    /// The grant tip when the relay refused. A change retries at once.
    tip: Option<String>,
}

#[derive(Default)]
struct Slot {
    hold: Option<Hold>,
    /// Why the current grant keeps this database's next Direct Sync file queued.
    #[cfg(feature = "direct-r2-dev")]
    grant_refusal: Option<String>,
    attempt: Option<Attempt>,
    /// `None` until [`note_pending`] has run in this process.
    pending: Option<u64>,
}

/// Record the pending count. The list reads it.
pub(crate) fn note_pending(database_id: &str, pending: u64) {
    slots().entry(database_id.to_owned()).or_default().pending = Some(pending);
}

/// Keep or clear why the current grant holds back the next Direct Sync file.
#[cfg(feature = "direct-r2-dev")]
pub(crate) fn note_grant_refusal(database_id: &str, reason: Option<String>) {
    slots()
        .entry(database_id.to_owned())
        .or_default()
        .grant_refusal = reason;
}

/// The reason [`note_grant_refusal`] keeps.
#[cfg(feature = "direct-r2-dev")]
pub(crate) fn grant_refusal(database_id: &str) -> Option<String> {
    slots()
        .get(database_id)
        .and_then(|slot| slot.grant_refusal.clone())
}

/// A relay append that stored the full batch.
pub(crate) fn note_confirmed(database_id: &str, pending: u64) {
    slots().entry(database_id.to_owned()).or_default().hold = None;
    note_pending(database_id, pending);
    note(
        database_id,
        PublishOutcome::Confirmed,
        StatusKind::Http(200),
    );
}

/// The relay refused this database's uploads. None are tried again for
/// [`HOLD_MS`], or until `tip` changes.
pub(crate) fn hold_uploads(database_id: &str, tip: Option<String>) {
    slots().entry(database_id.to_owned()).or_default().hold = Some(Hold {
        until_ms: fold_db::clock::unix_millis().saturating_add(HOLD_MS),
        tip,
    });
}

/// True while uploads of the database wait after a refusal.
pub(crate) fn uploads_held(database_id: &str, tip: Option<&str>) -> bool {
    slots().get(database_id).is_some_and(|slot| {
        slot.hold.as_ref().is_some_and(|hold| {
            fold_db::clock::unix_millis() < hold.until_ms && hold.tip.as_deref() == tip
        })
    })
}

/// A relay append that stopped. Prefer an HTTP status when the error names one.
pub(crate) fn note_failure(database_id: &str, reason: &str) {
    let (outcome, status) = classify(reason);
    note(database_id, outcome, status);
}

/// Publish report for one received database. A registration that is not a
/// signed log has no log of ours, so `pending` is 0. Otherwise `pending` is null
/// until [`note_pending`] has run in this process.
pub(crate) fn row(database_id: &str, signed_log: bool) -> DatabasesPublish {
    DatabasesPublish {
        pending: pending_count(database_id, signed_log),
        last_attempt: last_attempt(database_id),
    }
}

fn classify(reason: &str) -> (PublishOutcome, StatusKind) {
    if let Some(code) = http_status(reason) {
        let outcome = if code == 401 || code == 403 {
            PublishOutcome::Refused
        } else {
            PublishOutcome::Unconfirmed
        };
        return (outcome, StatusKind::Http(code));
    }
    if reason.contains("no usable cloud credentials") || reason.contains("no_credentials") {
        return (
            PublishOutcome::Unconfirmed,
            StatusKind::Reason(PublishFailure::NoCredentials),
        );
    }
    (PublishOutcome::Unconfirmed, StatusKind::Missing)
}

fn http_status(reason: &str) -> Option<u16> {
    let marker = "HTTP ";
    let start = reason.find(marker)? + marker.len();
    let digits: String = reason[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

fn note(database_id: &str, outcome: PublishOutcome, status: StatusKind) {
    slots().entry(database_id.to_owned()).or_default().attempt = Some(Attempt {
        at_ms: fold_db::clock::unix_millis(),
        outcome,
        status,
    });
}

fn pending_count(database_id: &str, signed_log: bool) -> Option<u64> {
    if !signed_log {
        return Some(0);
    }
    slots().get(database_id).and_then(|slot| slot.pending)
}

fn last_attempt(database_id: &str) -> Option<DatabasesPublishAttempt> {
    let attempt = slots()
        .get(database_id)
        .and_then(|slot| slot.attempt.clone())?;
    Some(DatabasesPublishAttempt {
        at_ms: attempt.at_ms,
        outcome: attempt.outcome,
        status: match attempt.status {
            StatusKind::Http(code) => Some(PublishStatus::Http { status: code }),
            StatusKind::Missing => None,
            StatusKind::Reason(reason) => Some(PublishStatus::Failure { reason }),
        },
    })
}

fn slots() -> std::sync::MutexGuard<'static, HashMap<String, Slot>> {
    static SLOTS: OnceLock<Mutex<HashMap<String, Slot>>> = OnceLock::new();
    SLOTS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
