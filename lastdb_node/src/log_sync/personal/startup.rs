//! The startup step of every database of the node: one that is behind what the relay kept
//! catches up before the node serves (`catch_up`).

use std::sync::Arc;

use super::owned_turn::owned_start;
use super::{catch_up, cited, engine, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;
use crate::registered_share::RegisteredShare;

/// The startup step of the personal database (`catch_up::start`), before the node serves.
async fn personal_start(host: &Host, client: &RelayClient, ask: &mut bool) -> Result<(), String> {
    let target = Arc::new(SyncDatabase::personal(host)?);
    let lock = engine::turn_lock(&host.home, &target.database_id);
    let _turn = lock.lock().await;
    let place = catch_up::Place {
        store: host.home.join("data"),
    };
    Box::pin(catch_up::start(host, client, target, &place, ask)).await
}

/// The startup step of a shared database this node received (`catch_up::start`), before the
/// node serves. Nothing runs before the replica holds the birth: its first turn learns it.
async fn member_start(
    host: &Host,
    client: &RelayClient,
    share: &RegisteredShare,
    ask: &mut bool,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, share.id.as_str());
    let _turn = lock.lock().await;
    let Ok(store) = crate::registered_share::receiver_store(host, &share.id) else {
        return Ok(());
    };
    let Some(birth) = cited::birth(&store).await? else {
        return Ok(());
    };
    let target = Arc::new(SyncDatabase::member(host, share, store, birth)?);
    let place = catch_up::Place {
        store: crate::registered_share::replica_dir(&host.home, &share.id)
            .map_err(|error| error.to_string())?,
    };
    Box::pin(catch_up::start(host, client, target, &place, ask)).await
}

/// The startup step of the one database `database_id`, right after its store opened for the
/// first time on the snapshot that [`catch_up::prepare_join`] installed: adopt the snapshot,
/// and wait for the lookups. The node serves, and nothing reached this store yet.
pub(in crate::log_sync) async fn start_joined(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
) {
    // Only the mark starts the catch-up here: the relay is not asked again.
    let mut ask = false;
    let received = crate::registered_share::resolve(&host.home, database_id)
        .ok()
        .flatten()
        .filter(|share| share.signed_log);
    let started = match &received {
        Some(share) => member_start(host, client, share, &mut ask).await,
        None => owned_start(host, client, database_id, &mut ask).await,
    };
    if let Err(error) = started {
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, %error, "a database this node joined did not adopt its snapshot");
    }
    catch_up::settle(host, database_id);
}

/// Catch up every database of this node that is behind what the relay kept: the ones
/// with a mark, and the ones the relay says are behind. The node calls it when it starts,
/// before it serves, so no request sees a store being replaced. A database that cannot catch
/// up now keeps its store and its mark, and the node serves it as it is. Every database that is
/// behind is prepared in this one pass, so one restart in place moves all of them in.
pub(in crate::log_sync) async fn catch_up_at_start(host: &Arc<Host>, client: &RelayClient) {
    let mut ask = true;
    let captures = host
        .default_store()
        .is_ok_and(|store| store.db_ops().native_runtime().captures_accepted());
    if captures {
        if let Err(error) = personal_start(host, client, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", %error, "the personal database did not catch up at start");
        }
        catch_up::settle(host, host.owned.default_id());
    }
    let owned = crate::host::owned::registered_databases(&host.home)
        .into_iter()
        .filter(|database| !database.default)
        .filter(|database| mutation_log::DatabaseId::from_hex(&database.id).is_ok());
    for database in owned {
        if let Err(error) = owned_start(host, client, &database.id, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "an owned shared database did not catch up at start");
        }
        catch_up::settle(host, &database.id);
    }
    let shares = crate::registered_share::list(&host.home).unwrap_or_default();
    for share in shares {
        if !share.signed_log || mutation_log::DatabaseId::from_hex(share.id.as_str()).is_err() {
            continue;
        }
        if let Err(error) = member_start(host, client, &share, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %share.id.as_str(), %error, "a received database did not catch up at start");
        }
        catch_up::settle(host, share.id.as_str());
    }
}
