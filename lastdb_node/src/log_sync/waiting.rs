//! A database whose creation this node did not learn yet waits, and its store is not open.
//!
//! The rule is the same for every database: its store opens once this node holds its creation.
//! A database this node made holds it from the start. One a link gave learns it from the
//! snapshot its owner published. While that cannot be read, or the owner made no grant yet, the
//! database is in the table of the node with that cause and a request to it is refused with it.
//! Each turn of the sync loop asks again ([`open_waiting`]). A database that another device of
//! this owner made comes with a restore, and waits until then.

use super::database_locks::DatabaseLocks;
use crate::host::Host;

const MADE_ELSEWHERE: &str =
    "another device of this owner made this database; restore this home to hold it";

/// What became of a database that waited.
pub(crate) enum Waited {
    /// Its store is open, and it answers requests.
    Open,
    /// It still waits. The table holds the cause.
    Waits,
    /// This node learned its creation, and its store did not open. The table holds the cause.
    Failed(String),
}

/// One at a time for each database: a request that joins it and the sync loop both come here.
static OPENING: DatabaseLocks = DatabaseLocks::new();

/// Look for the snapshot of the waiting database `database_id`, and open its store with it. A
/// request that joins a database calls it once, and the sync loop calls it each turn. It does
/// nothing for a database that does not wait.
#[inline(never)]
pub(crate) fn open_waiting<'a>(
    host: &'a Host,
    database_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Waited> + Send + 'a>> {
    Box::pin(open_waiting_inner(host, database_id))
}

async fn open_waiting_inner(host: &Host, database_id: &str) -> Waited {
    let opening = OPENING.of(&host.home, database_id);
    let _one = opening.lock().await;
    let Some(entry) = host.databases.waiting_entry(database_id) else {
        return match host.databases.get(database_id) {
            Some(_) => Waited::Open,
            None => Waited::Failed("its store is not open on this node".to_owned()),
        };
    };
    if let Some(waited) = super::direct_r2::share::open_waiting(host, &entry).await {
        return waited;
    }
    host.databases
        .still_waits(database_id, MADE_ELSEWHERE.to_owned());
    Waited::Waits
}
