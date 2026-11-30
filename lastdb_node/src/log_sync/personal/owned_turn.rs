//! One turn of a shared database this node owns, with the personal engine.

use std::sync::Arc;

use mutation_log::NodeKey;

use super::{catch_up, cited, engine, is_unborn_403, member_birth, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// One turn of the shared database `database_id` this node owns: learn its birth
/// when this device joined it by id, then run the engine's turn (`engine::turn_of`):
/// read the other owner devices and the members' proposals, decide the proposals
/// and renew the grants that are due, send the spool, sweep, and publish a snapshot
/// when one is due. Nothing runs, and nothing fails, while the relay holds no birth
/// for a device that joined. A device behind what the relay kept leaves a mark, and its
/// store catches up when the node starts (`catch_up`).
pub(in crate::log_sync) async fn owned_turn(
    host: &Arc<Host>,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    let database = host
        .databases
        .get(database_id)
        .ok_or("this shared database is not open on this node")?;
    let store = Arc::clone(&database.store);
    let author = crate::database_author::of(&host.home, database_id)
        .ok_or("this shared database does not sign its writes on this node")?;
    // The store keeps the birth this device minted as a replica keeps it: its row
    // and the head row of the birth stream. A device that joined learns it.
    let birth = if let Some(minted) = author.birth_entry() {
        cited::keep_birth(&store, minted).await?;
        minted.clone()
    } else {
        let node = NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex();
        match member_birth::learn(&store, client, database_id, &node).await {
            Ok(Some(learned)) => learned,
            Ok(None) => return Ok(()),
            Err(error) if is_unborn_403(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
    };
    let target = Arc::new(SyncDatabase::of(host, &database, birth)?);
    // A database with a catch-up mark runs no turn, but for the last step of the catch-up.
    let ctx = Ctx {
        host,
        target: Arc::clone(&target),
    };
    if !catch_up::in_turn(&ctx, client).await? {
        return Ok(());
    }
    // A device that reads behind what the relay kept after a snapshot leaves the mark: its
    // store takes the owner's snapshot when the node starts.
    let turned = Box::pin(engine::turn_of(host, client, target)).await;
    if turned.as_ref().is_err_and(|error| catch_up::behind(error)) {
        catch_up::note_behind(host, database_id);
    }
    turned
}
