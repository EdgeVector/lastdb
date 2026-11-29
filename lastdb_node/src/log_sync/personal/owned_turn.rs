//! One turn of a shared database this node owns, with the personal engine.

use std::sync::Arc;

use mutation_log::{entry_hash, NodeKey};

use super::{cited, engine, is_unborn_403, member_birth, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// One turn of the shared database `database_id` this node owns: learn its birth
/// when this device joined it by id, then run the engine's turn (`engine::turn_of`):
/// read the other owner devices and the members' proposals, decide the proposals
/// and renew the grants that are due, and send the spool. Nothing runs, and
/// nothing fails, while the relay holds no birth for a device that joined.
pub(in crate::log_sync) async fn owned_turn(
    host: &Arc<Host>,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    let store = crate::log_sync::store_for(host, database_id)
        .ok_or("this shared database is not open on this node")?;
    let author = crate::database_author::owned(&host.home, database_id)
        .ok_or("this shared database does not sign its writes on this node")?;
    let birth = match author.birth_entry() {
        // The store keeps the birth this device minted as a replica keeps it: its
        // row and the head row of the birth stream.
        Some(minted) => {
            cited::keep_owned_birth(&store, minted).await?;
            minted.clone()
        }
        None => {
            let node = NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
            match member_birth::learn(&store, client, database_id, &node).await {
                Ok(Some(learned)) => learned,
                Ok(None) => return Ok(()),
                Err(error) if is_unborn_403(&error) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    };
    // A device that joined the database signs once it holds the birth.
    let hash = entry_hash(&birth).map_err(|error| error.to_string())?;
    author.bind_birth(hash, birth.header().lamport);
    let target = SyncDatabase::owned(host, database_id, store, birth)?;
    Box::pin(engine::turn_of(host, client, Arc::new(target))).await
}
