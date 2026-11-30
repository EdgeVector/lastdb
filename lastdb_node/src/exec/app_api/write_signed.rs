//! The signed-log side of an `/v1/write`.
//!
//! A database this node owns signs a write in the commit that stores it
//! (`crate::database_author`), and sync sends it from the store's spool. The
//! store names this node as the writer of each record it commits, so
//! `created_by` and `updated_by` name it on every node. A received database
//! refuses `/v1/write`: a member changes it only by a proposal.

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::log_sync::{wake_loop, write_target};

/// Before the commit of a write to a database this node owns. A store that signs its writes
/// cannot sign before its author knows the birth: a device that joined a database by id
/// learns it from the relay, and until then a write is refused with `birth_pending`.
pub(super) fn prepare_owned(host: &Host, selector: Option<&str>) -> Result<(), HostError> {
    let Some(target) = write_target(host, selector) else {
        return Ok(());
    };
    let author = crate::database_author::of(&host.home, &target.id);
    if author.is_some_and(|author| author.birth().is_none()) {
        return Err(HostError::birth_pending());
    }
    Ok(())
}

/// After the commit. A write to the personal database or to a shared database
/// this node owns is in the store's spool already, signed: sync wakes.
pub(super) fn mirror_committed(host: &Host, selector: Option<&str>) {
    if write_target(host, selector).is_some() {
        wake_loop();
    }
}
