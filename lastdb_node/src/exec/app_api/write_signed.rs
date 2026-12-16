//! The signed-log side of an `/app/v6/write` that the node applies.
//!
//! A database whose author may write directly signs a write in the commit that
//! stores it (`crate::database_author`), and sync sends it from the store's
//! spool. The store names this node as the writer of each record it commits, so
//! `created_by` and `updated_by` name it on every node.

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::log_sync::wake_loop;

/// Before the commit of a write to the database `database_id`. A store that signs its
/// writes cannot sign before its author knows the birth: a device that joined a database
/// by id learns it from the relay, and until then a write is refused with `creation_pending`.
pub(super) fn prepare_owned(host: &Host, database_id: &str) -> Result<(), HostError> {
    let author = crate::database_author::of(&host.home, database_id);
    if author.is_some_and(|author| author.creation().is_none()) {
        return Err(HostError::creation_pending());
    }
    Ok(())
}

/// After the commit. The write is in the store's spool already, signed: sync wakes.
pub(super) fn mirror_committed(database_id: &str) {
    wake_loop(database_id);
}
