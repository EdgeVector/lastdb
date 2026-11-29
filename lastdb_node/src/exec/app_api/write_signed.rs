//! The signed-log side of an `/v1/write` to a shared database this node owns.
//!
//! The personal database and each shared database this node owns sign a write
//! in the commit that stores it (`crate::database_author`), and sync sends it
//! from the store's spool. A received database refuses `/v1/write`: a member
//! changes it only by a proposal.

use fold_db::schema::types::Mutation;

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::log_sync::{wake_loop, write_target};

/// The 64-hex id of the shared database this node owns that `selector` names.
fn owned_shareable_id(host: &Host, selector: Option<&str>) -> Option<String> {
    let target = write_target(host, selector)?;
    if target.personal {
        return None;
    }
    crate::host::owned::find_shareable_database(&host.home, &target.id)
        .ok()
        .map(|entry| entry.id)
}

/// Before the commit of a write to a shared database this node owns: each
/// mutation names this node as its writer, so `created_by` and `updated_by`
/// name it on every node. A device that joined the database by id cannot sign
/// before the birth arrives from the relay; such a write is refused with
/// `birth_pending`.
pub(super) fn prepare_owned(
    host: &Host,
    selector: Option<&str>,
    mutations: &mut [Mutation],
) -> Result<(), HostError> {
    let Some(id) = owned_shareable_id(host, selector) else {
        return Ok(());
    };
    if !crate::log_sync::owned_can_sign(host, &id) {
        return Err(HostError::birth_pending());
    }
    let writer = mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
    for mutation in mutations {
        mutation.writer = Some(writer.clone());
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
