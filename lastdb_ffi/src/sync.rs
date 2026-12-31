//! Sync, and the list of what changed. Nothing syncs until the app calls [`Node::sync`].

use std::time::Duration;

use lastdb_node::embedded;

use crate::{FfiError, Node};

/// How the sync of one database ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum SyncOutcome {
    Ok,
    /// The cloud could not be reached. What this device wrote stays here and goes out later.
    Offline,
    /// This node may not read or write the database now.
    NoAccess,
    /// The account that owns the database has to pay first.
    PaymentRequired,
    /// The database needs a new share link from its owner.
    LinkOutdated,
    /// Anything else. `reason` says what.
    Failed,
}

/// The sync of one database.
#[derive(Clone, Debug, uniffi::Record)]
pub struct DatabaseSync {
    pub id: String,
    pub outcome: SyncOutcome,
    /// Why the outcome is not `Ok`, for a log. Decide by `outcome`, not by this text.
    pub reason: Option<String>,
    /// Entries of this device that the cloud has not confirmed.
    pub unsent: u64,
    /// The time ran out before the work did. Sync again.
    pub more: bool,
}

/// One sync of the node.
#[derive(Clone, Debug, uniffi::Record)]
pub struct SyncReport {
    pub databases: Vec<DatabaseSync>,
    /// When another sync is worth its cost. A hint the app may ignore.
    pub next_in_ms: u64,
}

/// One changed record.
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChangedRecord {
    pub seq: u64,
    pub schema: String,
    pub hash: Option<String>,
    pub range: Option<String>,
    pub deleted: bool,
}

/// One page of the changed records of a database.
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChangesPage {
    /// When this differs from the id the app saved, read everything again.
    pub id: String,
    /// The newest number in the list. While `through` is below it, ask again.
    pub head: u64,
    /// Save this, and pass it as `after` the next time.
    pub through: u64,
    /// The list no longer goes back to `after`: read everything again, then go on from `head`.
    pub gap: bool,
    pub changes: Vec<ChangedRecord>,
}

#[uniffi::export]
impl Node {
    /// Send what this node wrote, and read what others wrote, in every database that syncs.
    ///
    /// Every database gets one turn, and one that finds more goes on for up to `budget_ms`. A
    /// turn that has started is finished, so the call can end later than that. One database that
    /// cannot sync does not stop the others. A call made while another runs returns its report.
    ///
    /// # Errors
    ///
    /// The node is closed, has no cloud connection, or a catch-up could not reopen the store.
    /// Being offline is not an error.
    pub fn sync(&self, budget_ms: u64) -> Result<SyncReport, FfiError> {
        self.inner
            .sync(Duration::from_millis(budget_ms))
            .map(report)
            .map_err(FfiError::node)
    }

    /// Up to 500 records of `database` that changed after `after`, by a sync or by this app. The
    /// first time, pass 0. It reads this device only.
    ///
    /// # Errors
    ///
    /// There is no such open database, or the read was refused.
    pub fn changes(&self, database: &str, after: u64) -> Result<ChangesPage, FfiError> {
        self.inner
            .changes(database, after)
            .map(page)
            .map_err(FfiError::node)
    }
}

fn report(report: embedded::SyncReport) -> SyncReport {
    SyncReport {
        databases: report
            .databases
            .into_iter()
            .map(|one| DatabaseSync {
                id: one.id,
                outcome: outcome(one.outcome),
                reason: one.reason,
                unsent: one.unsent,
                more: one.more,
            })
            .collect(),
        next_in_ms: report.next_in_ms,
    }
}

fn outcome(outcome: embedded::SyncOutcome) -> SyncOutcome {
    match outcome {
        embedded::SyncOutcome::Ok => SyncOutcome::Ok,
        embedded::SyncOutcome::Offline => SyncOutcome::Offline,
        embedded::SyncOutcome::NoAccess => SyncOutcome::NoAccess,
        embedded::SyncOutcome::PaymentRequired => SyncOutcome::PaymentRequired,
        embedded::SyncOutcome::LinkOutdated => SyncOutcome::LinkOutdated,
        embedded::SyncOutcome::Failed => SyncOutcome::Failed,
    }
}

fn page(page: embedded::ChangesPage) -> ChangesPage {
    ChangesPage {
        id: page.id,
        head: page.head,
        through: page.through,
        gap: page.gap,
        changes: page
            .changes
            .into_iter()
            .map(|one| ChangedRecord {
                seq: one.seq,
                schema: one.schema,
                hash: one.hash,
                range: one.range,
                deleted: one.deleted,
            })
            .collect(),
    }
}
