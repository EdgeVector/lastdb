//! The startup step of every database of the node: one that is behind what the relay kept
//! catches up before the node serves (`catch_up`).

use std::sync::Arc;

use super::database::held_birth;
use super::{catch_up, engine, SyncDatabase};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// The startup step of one database of the table (`catch_up::start`), before the node serves
/// it. Nothing runs while this node does not hold the birth of the database: its first turn
/// learns it. Nothing runs for a store that does not capture its writes: it has no stream.
async fn start(
    host: &Host,
    client: &RelayClient,
    database: &Database,
    ask: &mut bool,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, &database.id);
    let _turn = lock.lock().await;
    if !database.store.db_ops().native_runtime().captures_accepted() {
        return Ok(());
    }
    let Some(birth) = held_birth(host, database).await? else {
        return Ok(());
    };
    let target = Arc::new(SyncDatabase::of(host, database, birth)?);
    let place = catch_up::Place {
        store: database.folder.clone(),
    };
    Box::pin(catch_up::start(host, client, target, &place, ask)).await
}

/// The startup step of the one database `database_id`, right after its store opened for the
/// first time on the snapshot that [`catch_up::prepare_join`] installed: adopt the snapshot.
/// The node serves, and nothing reached this store yet. Returns `Err` when adoption failed
/// so the caller keeps the store closed instead of releasing an unadopted snapshot.
pub(in crate::log_sync) async fn start_joined(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), String> {
    // Only the mark starts the catch-up here: the relay is not asked again.
    let mut ask = false;
    let started = match host.databases.get(database_id) {
        Some(database) => start(host, client, &database, &mut ask).await,
        None => Err("its store is not open on this node".to_owned()),
    };
    catch_up::settle(host, database_id);
    if let Err(error) = started {
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "a database this node joined did not adopt its snapshot");
        return Err(error);
    }
    Ok(())
}

/// Catch up every database of this node that is behind what the relay kept: the ones
/// with a mark, and the ones the relay says are behind. The node calls it when it starts,
/// before it serves, so no request sees a store being replaced. A database that cannot catch
/// up now keeps its store and its mark, and the node serves it as it is. Every database that is
/// behind is prepared in this one pass over the table, so one restart in place moves all of
/// them in. The pass starts with the default database, so a relay that stops answering is
/// asked about that one first.
pub(in crate::log_sync) async fn catch_up_at_start(host: &Arc<Host>, client: &RelayClient) {
    let mut ask = true;
    let mut databases = host.databases.all();
    databases.sort_by_key(|database| database.id != host.owned.default_id());
    for database in databases {
        if mutation_log::DatabaseId::from_hex(&database.id).is_err() {
            continue;
        }
        if let Err(error) = start(host, client, &database, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "a database did not catch up at start");
        }
        catch_up::settle(host, &database.id);
    }
}
