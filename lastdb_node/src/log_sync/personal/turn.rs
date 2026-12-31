//! One sync turn of one database of the node, whichever database it is.
//!
//! Every database of the table runs [`turn`]: the database the recovery phrase names, a
//! database this node made or joined as an owner, and one a link gave. The steps are the
//! same. What this node may do in the turn comes from the creation and the grants of the
//! database (`permission`): an owner device decides proposals, sweeps and publishes the
//! snapshot; any other device sends its proposals.

use std::sync::Arc;

use mutation_log::NodeKey;

use super::database::held_creation;
use super::{catch_up, cited, engine, is_unborn_403, member_creation, normalize_error};
use super::{Ctx, SyncDatabase};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// The creation of `database`: the one this node holds, or the one the relay gives the first
/// time. `None` while the relay holds no creation this node may read.
pub(super) async fn creation_of(
    host: &Host,
    client: &RelayClient,
    database: &Database,
) -> Result<Option<mutation_log::SignedEntry>, String> {
    if let Some(held) = held_creation(host, database).await? {
        return Ok(Some(held));
    }
    let node = NodeKey::from_bytes(host.keypair.public_key_bytes());
    let owner = match &database.keys {
        crate::host::databases::KeySource::Link { owner, .. } => owner.to_hex(),
        _ => node.to_hex(),
    };
    match member_creation::learn(&database.store, client, &database.id, &owner).await {
        Err(error) if is_unborn_403(&error) => Ok(None),
        learned => learned,
    }
}

/// The database `database` with the creation this node holds, for a step that does not ask
/// the relay for it. `None` while this node did not learn the creation.
async fn target_of(host: &Host, database: &Database) -> Result<Option<Arc<SyncDatabase>>, String> {
    match held_creation(host, database).await? {
        Some(creation) => Ok(Some(Arc::new(SyncDatabase::of(host, database, creation)?))),
        None => Ok(None),
    }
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

/// One sync turn of `database`: learn its creation when this node does not hold it, keep the
/// creation in the store, then run the engine's turn (`engine::turn_of`): read the other
/// streams, decide and renew on an owner device, send the spool, sweep, and publish a
/// snapshot when one is due. Nothing runs, and nothing fails, while the relay holds no creation
/// this node may read. A device behind what the relay kept leaves a mark, and its store
/// catches up when the node starts (`catch_up`).
pub(in crate::log_sync) async fn turn(
    host: &Arc<Host>,
    client: &RelayClient,
    database: &Database,
) -> Result<TurnOutcome, String> {
    let lock = engine::turn_lock(&host.home, &database.id);
    let _turn = lock.lock().await;
    if !host.databases.is_serving(database) {
        return Ok(TurnOutcome {
            shared: database.is_shared(),
            ..TurnOutcome::default()
        });
    }
    let creation = match creation_of(host, client, database).await {
        Ok(Some(creation)) => creation,
        Ok(None) => {
            host.cloud_sync
                .record_download(&database.id, None, None, false);
            return Ok(TurnOutcome {
                shared: database.is_shared(),
                ..TurnOutcome::default()
            });
        }
        Err(error) => {
            let shown = Some(normalize_error(&error));
            host.cloud_sync
                .record_download(&database.id, None, shown, false);
            return Err(error);
        }
    };
    // Every store keeps its creation: its row and the head row of the creation stream.
    cited::keep_creation(&database.store, &creation).await?;
    let target = Arc::new(SyncDatabase::of(host, database, creation)?);
    // A database with a catch-up mark runs no turn, but for the last step of the catch-up.
    let ctx = Ctx {
        host,
        target: Arc::clone(&target),
    };
    if !catch_up::in_turn(&ctx, client).await? {
        return Ok(TurnOutcome {
            received: true,
            shared: database.is_shared() || !target.may(mutation_log::Operation::DepositSegment),
            ..TurnOutcome::default()
        });
    }
    // A device that reads behind what the relay kept leaves the mark and asks for a soft
    // restart inside `engine::turn_of` when its stream read fails behind the trim.
    Box::pin(engine::turn_of(host, client, target)).await
}

/// Only the send step of a turn of `database`: list the streams and send what the spool
/// holds. It does not read the other streams, sweep the relay or pause a snapshot. A drain
/// before a stop calls it, and it waits for a turn that is running. A database whose creation
/// this node does not hold has nothing to send.
pub(in crate::log_sync) async fn send_spool(
    host: &Host,
    client: &RelayClient,
    database: &Database,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, &database.id);
    let _turn = lock.lock().await;
    if !host.databases.is_serving(database) {
        return Ok(());
    }
    match target_of(host, database).await? {
        Some(target) => engine::send_spool_of(host, client, target).await,
        None => Ok(()),
    }
}

/// True while the spool of `database`, a snapshot request, or a sweep holds work for the
/// sync loop.
pub(crate) fn pending(host: &Host, database: &Database) -> bool {
    let runtime = database.store.db_ops().native_runtime();
    engine::pending_of(&host.home, &runtime, &database.id)
}

/// True when `error`, of a turn, repeats each turn while the first snapshot of a home waits:
/// the refusal was logged when the relay gave it.
pub(in crate::log_sync) fn waits_for_first_snapshot(error: &str) -> bool {
    error.starts_with(super::snapshot_upload::TOO_LARGE)
}
