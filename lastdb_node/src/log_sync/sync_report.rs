//! What one sync of an embedded node did, database by database.

use super::direct_r2::{texts, AdmissionError};
use super::personal;
use crate::host::cloud_sync::is_payment_refusal;

/// How the sync of one database ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncOutcome {
    /// Every turn it got was clean.
    Ok,
    /// The cloud could not be reached.
    Offline,
    /// The cloud, or the owner's grants, refuse this node.
    NoAccess,
    /// The account that owns the database has to pay first.
    PaymentRequired,
    /// The database was opened with a link that no longer says where it is. It needs a new one.
    LinkOutdated,
    /// Anything else. `reason` says what.
    Failed,
}

/// The sync of one database.
#[derive(Clone, Debug)]
pub struct DatabaseSync {
    pub id: String,
    pub outcome: SyncOutcome,
    /// Why the outcome is not [`SyncOutcome::Ok`], for a log. An app decides by `outcome`.
    pub reason: Option<String>,
    /// Entries of this device that the cloud has not confirmed.
    pub unsent: u64,
    /// The time ran out before the work did.
    pub more: bool,
}

/// One sync of a node.
#[derive(Clone, Debug, Default)]
pub struct SyncReport {
    pub databases: Vec<DatabaseSync>,
    /// When another sync is worth its cost. A hint only.
    pub next_in_ms: u64,
}

/// How one database ended, before the node adds what it has not sent.
#[derive(Clone, Debug)]
pub(crate) struct Ended {
    pub(crate) outcome: SyncOutcome,
    pub(crate) reason: Option<String>,
    pub(crate) more: bool,
    /// It read or sent something.
    pub(crate) moved: bool,
}

impl Ended {
    pub(crate) fn clean(more: bool, moved: bool) -> Self {
        Self {
            outcome: SyncOutcome::Ok,
            reason: None,
            more,
            moved,
        }
    }

    /// Reading went on, but the owner's grants hold back what this node wrote.
    pub(crate) fn held(reason: String, more: bool, moved: bool) -> Self {
        Self {
            outcome: SyncOutcome::NoAccess,
            reason: Some(reason),
            more,
            moved,
        }
    }

    fn refused(outcome: SyncOutcome, reason: &str) -> Self {
        Self {
            outcome,
            reason: Some(reason.to_owned()),
            more: false,
            moved: false,
        }
    }

    pub(crate) fn failed(reason: &str) -> Self {
        Self::refused(SyncOutcome::of_text(reason), reason)
    }

    pub(in crate::log_sync) fn of_admission(error: &AdmissionError) -> Self {
        let outcome = if error.is_payment() {
            SyncOutcome::PaymentRequired
        } else if error.is_forbidden() || error.is_retired() {
            SyncOutcome::NoAccess
        } else {
            SyncOutcome::of_text(&error.message)
        };
        Self::refused(outcome, &error.message)
    }
}

impl SyncOutcome {
    /// Sort a failure that reached the turn as text.
    fn of_text(reason: &str) -> Self {
        let holds = |texts: &[&str]| texts.iter().any(|text| reason.contains(text));
        if is_payment_refusal(reason) {
            Self::PaymentRequired
        } else if holds(&[texts::NO_LOCATOR]) {
            Self::LinkOutdated
        } else if holds(&texts::UNREACHABLE) {
            Self::Offline
        } else if holds(&[texts::NO_GRANT, texts::READ_DENIED])
            || personal::is_retired(reason)
            || personal::is_unborn_403(reason)
        {
            Self::NoAccess
        } else {
            Self::Failed
        }
    }
}
