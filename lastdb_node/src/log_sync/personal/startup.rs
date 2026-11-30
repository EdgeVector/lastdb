//! The startup step of every database of the node: one that is behind what the relay kept
//! catches up before the node serves (`catch_up`).

use std::sync::Arc;

use super::owned_turn::owned_start;
use super::{catch_up, cited, engine, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;
use crate::registered_share::RegisteredShare;

/// The startup step of the personal database (`catch_up::start`), before the node serves.
async fn personal_start(
    host: &Arc<Host>,
    client: &RelayClient,
    ask: &mut bool,
) -> Result<(), String> {
    let target = Arc::new(SyncDatabase::personal(host)?);
    let lock = engine::turn_lock(&host.home, &target.database_id);
    let _turn = lock.lock().await;
    let place = catch_up::Place::Personal;
    Box::pin(catch_up::start(host, client, target, place, ask)).await
}

/// Before the host boots: move the personal store's installed snapshot in, when a start marked
/// that move as begun (`catch_up`).
pub(in crate::log_sync) fn move_personal_snapshot_in(home: &std::path::Path) -> Result<(), String> {
    catch_up::move_in(home)
}

/// The startup step of a shared database this node received (`catch_up::start`), before the
/// node serves. Nothing runs before the replica holds the birth: its first turn learns it.
async fn member_start(
    host: &Arc<Host>,
    client: &RelayClient,
    share: &RegisteredShare,
    ask: &mut bool,
) -> Result<(), String> {
    let lock = engine::turn_lock(&host.home, share.id.as_str());
    let _turn = lock.lock().await;
    crate::registered_share::resume_install(&host.home, &share.id)
        .map_err(|error| error.to_string())?;
    let Ok(store) = crate::registered_share::receiver_store(host, &share.id).await else {
        return Ok(());
    };
    let Some(birth) = cited::birth(&store).await? else {
        return Ok(());
    };
    let target = Arc::new(SyncDatabase::member(host, share, store, birth)?);
    Box::pin(catch_up::start(
        host,
        client,
        target,
        catch_up::Place::Member(share),
        ask,
    ))
    .await
}

/// Catch up every database of this node that is behind what the relay kept: the ones
/// with a mark, and the ones the relay says are behind. The node calls it when it starts,
/// before it serves, so no request sees a store being replaced. A database that cannot catch
/// up now keeps its store and its mark, and the node serves it as it is.
pub(in crate::log_sync) async fn catch_up_at_start(host: &Arc<Host>, client: &RelayClient) {
    let mut ask = true;
    if host.db.db_ops().native_runtime().captures_accepted() {
        if let Err(error) = personal_start(host, client, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", %error, "the personal database did not catch up at start");
        }
        if let Ok(owner) = host.owned.owner() {
            catch_up::settle(&host.home, &owner.id);
        }
        // The personal store moves while no host is up: the node restarts in place first.
        if crate::soft_restart::requested() {
            return;
        }
    }
    let owned = crate::host::owned::registered_databases(&host.home)
        .into_iter()
        .filter(|database| database.kind == "shareable")
        .filter(|database| mutation_log::DatabaseId::from_hex(&database.id).is_ok());
    for database in owned {
        if let Err(error) = owned_start(host, client, &database.id, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "an owned shared database did not catch up at start");
        }
        catch_up::settle(&host.home, &database.id);
    }
    let shares = crate::registered_share::list(&host.home).unwrap_or_default();
    for share in shares {
        if !share.signed_log || mutation_log::DatabaseId::from_hex(share.id.as_str()).is_err() {
            continue;
        }
        if let Err(error) = member_start(host, client, &share, &mut ask).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %share.id.as_str(), %error, "a received database did not catch up at start");
        }
        catch_up::settle(&host.home, share.id.as_str());
    }
}
