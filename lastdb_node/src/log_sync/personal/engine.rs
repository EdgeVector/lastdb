//! What one sync turn of a database reports, and the lock that lets one run at a time.

use std::path::Path;
use std::sync::Arc;

use crate::log_sync::database_locks::DatabaseLocks;

/// One turn, or one send of the spool, of a database runs at a time, by home and database id.
/// A turn of one database does not wait for a turn of another.
pub(in crate::log_sync) fn turn_lock(
    home: &Path,
    database_id: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    static TURNS: DatabaseLocks = DatabaseLocks::new();
    TURNS.of(home, database_id)
}

#[derive(Default)]
pub(in crate::log_sync) struct TurnOutcome {
    pub(in crate::log_sync) received: bool,
    /// The turn stopped at its time limit while it still found files.
    pub(in crate::log_sync) more: bool,
    pub(in crate::log_sync) renewal_at_ms: Option<u64>,
    pub(in crate::log_sync) inbox_due_at_ms: Option<u64>,
    pub(in crate::log_sync) shared: bool,
    pub(in crate::log_sync) has_active_submitters: bool,
    pub(in crate::log_sync) has_pending_proposals: bool,
}
