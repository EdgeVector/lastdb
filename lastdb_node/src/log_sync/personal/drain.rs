//! The last relay turn of a database before its home moves to Direct Sync.

use std::sync::Arc;

use super::database::held_creation;
use super::{catch_up, engine, hold, incoming, normalize_error, turn};
use super::{Ctx, SyncDatabase};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

const UNSENT: &str = "writes still wait to be sent to the relay";
const UNREAD: &str = "the relay holds entries this node has not applied yet";

/// One turn of `database`, then one more read. `Ok` when the relay holds every write the node
/// had when this began, and the node holds every entry the read found.
pub(in crate::log_sync) async fn drain(
    host: &Arc<Host>,
    client: &RelayClient,
    database: &Database,
) -> Result<(), String> {
    let runtime = database.store.db_ops().native_runtime();
    let wrote = runtime.accepted_status().head;
    turn(host, client, database)
        .await
        .map_err(|error| normalize_error(&error))?;
    let lock = engine::turn_lock(&host.home, &database.id);
    let _turn = lock.lock().await;
    let status = runtime.accepted_status();
    if status.snapshot_required || status.acked < wrote {
        return Err(UNSENT.into());
    }
    if catch_up::has_mark(&host.home, &database.id)? {
        return Err("behind the relay: the node catches up first".into());
    }
    let Some(creation) = held_creation(host, database).await? else {
        // Nothing was written, and the relay gave no creation: there is nothing to finish.
        return if wrote == 0 {
            Ok(())
        } else {
            Err(UNSENT.into())
        };
    };
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, database, creation)?),
    };
    let applied = match incoming::receive(&ctx, client, false).await {
        Ok((_, Ok(applied))) => applied,
        // A relay that never heard of an empty database has nothing to give.
        Err(error) if wrote == 0 && error.is_unborn_403() => return Ok(()),
        Ok((_, Err(error))) => return Err(normalize_error(&error)),
        Err(error) => return Err(normalize_error(&error.message)),
    };
    if !applied.settled() || !hold::held(&ctx).await?.is_empty() {
        return Err(UNREAD.into());
    }
    Ok(())
}
