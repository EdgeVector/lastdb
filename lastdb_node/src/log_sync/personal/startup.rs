//! The startup step of every database of the node: one that is behind what the relay kept
//! catches up before the node serves (`catch_up`).

use std::collections::HashMap;
use std::sync::Arc;

use mutation_log::SignedEntry;

use super::database::held_creation;
use super::{catch_up, cited, engine, SyncDatabase};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// The startup step of one database of the table (`catch_up::start`), before the node serves
/// it. Nothing runs while this node does not hold the creation of the database: its first turn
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
    let creation = match catch_up::replacing_creation(&host.home, &database.id)? {
        Some(creation) => Some(creation),
        None => held_creation(host, database).await?,
    };
    let Some(creation) = creation else {
        return Ok(());
    };
    let target = Arc::new(SyncDatabase::of(host, database, creation.clone())?);
    let place = catch_up::Place {
        store: database.folder.clone(),
    };
    Box::pin(catch_up::start(host, client, target, &place, ask)).await?;
    if cited::creation(&database.store).await?.is_none() {
        cited::keep_creation(&database.store, &creation).await?;
    }
    Ok(())
}

/// Why opening a joined database did not complete.
pub(in crate::log_sync) enum JoinError {
    /// A transient relay or catch-up tail failure: clean up any fresh join and retry later.
    Retry(String),
    /// A permanent local or snapshot-adoption failure: fail closed without re-queuing.
    Fatal(String),
}

/// The startup step of the one database `database_id`, right after its store opened for the
/// first time on the snapshot that [`catch_up::prepare_join`] installed: adopt the snapshot.
/// The node serves, and nothing reached this store yet. Returns `Err` when adoption or the
/// initial tail pull failed so the caller keeps the store closed instead of releasing an
/// unadopted or stale snapshot.
pub(in crate::log_sync) fn start_joined<'a>(
    host: &'a Host,
    client: &'a RelayClient,
    database_id: &'a str,
    joined_creation: Option<Box<SignedEntry>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JoinError>> + Send + 'a>> {
    Box::pin(start_joined_inner(
        host,
        client,
        database_id,
        joined_creation,
    ))
}

async fn start_joined_inner(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
    joined_creation: Option<Box<SignedEntry>>,
) -> Result<(), JoinError> {
    let started = Box::pin(adopt_joined(host, client, database_id, joined_creation)).await;
    catch_up::settle(host, database_id);
    if let Err(error) = started {
        let message = match &error {
            JoinError::Retry(msg) | JoinError::Fatal(msg) => msg.as_str(),
        };
        tracing::warn!(target: "lastdbd::log_sync", id = %database_id, error = %message, "a database this node joined did not finish startup");
        return Err(error);
    }
    Ok(())
}

async fn adopt_joined(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
    joined_creation: Option<Box<SignedEntry>>,
) -> Result<(), JoinError> {
    let Some(database) = host.databases.get(database_id) else {
        return Err(JoinError::Fatal(
            "its store is not open on this node".to_owned(),
        ));
    };
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    if !database.store.db_ops().native_runtime().captures_accepted() {
        return Err(JoinError::Fatal(
            "the joined database store does not capture accepted writes".to_owned(),
        ));
    }
    let creation = match joined_creation {
        Some(creation) => Some(creation),
        None => catch_up::replacing_creation(&host.home, database_id)
            .map_err(JoinError::Fatal)?
            .map(Box::new),
    };
    let creation = match creation {
        Some(creation) => creation,
        None => held_creation(host, &database)
            .await
            .map_err(JoinError::Fatal)?
            .map(Box::new)
            .ok_or_else(|| {
                JoinError::Fatal(
                    "the joined database has no verified creation to adopt its snapshot".to_owned(),
                )
            })?,
    };
    let target =
        Arc::new(SyncDatabase::of(host, &database, (*creation).clone()).map_err(JoinError::Fatal)?);
    let place = catch_up::Place {
        store: database.folder.clone(),
    };
    // Only the mark starts the catch-up here: the relay is not asked again.
    let mut ask = false;
    if let Err(error) = Box::pin(catch_up::start(host, client, target, &place, &mut ask)).await {
        return if matches!(catch_up::is_replacing(&host.home, database_id), Ok(false)) {
            Err(JoinError::Retry(error))
        } else {
            Err(JoinError::Fatal(error))
        };
    }
    if catch_up::has_mark(&host.home, database_id).map_err(JoinError::Fatal)? {
        return Err(JoinError::Fatal(
            "the joined database did not finish adopting its snapshot".to_owned(),
        ));
    }
    if Box::pin(cited::creation(&database.store))
        .await
        .map_err(JoinError::Fatal)?
        .is_none()
    {
        Box::pin(cited::keep_creation(&database.store, &creation))
            .await
            .map_err(JoinError::Fatal)?;
    }
    Ok(())
}

/// Pull remote streams once for a newly joined database that opened without a snapshot,
/// before it is released to live requests.
#[inline(never)]
pub(in crate::log_sync) fn pull_joined<'a>(
    host: &'a Host,
    client: &'a RelayClient,
    database_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JoinError>> + Send + 'a>> {
    Box::pin(pull_joined_inner(host, client, database_id))
}

async fn pull_joined_inner(
    host: &Host,
    client: &RelayClient,
    database_id: &str,
) -> Result<(), JoinError> {
    let Some(database) = host.databases.get(database_id) else {
        return Err(JoinError::Fatal(
            "its store is not open on this node".to_owned(),
        ));
    };
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    let creation = held_creation(host, &database)
        .await
        .map_err(JoinError::Fatal)?
        .ok_or_else(|| {
            JoinError::Fatal(
                "the joined database has no verified creation for its initial tail pull".to_owned(),
            )
        })?;
    let target = Arc::new(SyncDatabase::of(host, &database, creation).map_err(JoinError::Fatal)?);
    let ctx = super::Ctx { host, target };
    catch_up::pull_tail(&ctx, client)
        .await
        .map_err(JoinError::Retry)
}

/// Catch up every database of this node that is behind what the relay kept: the ones
/// with a mark, and the ones the relay says are behind. The node calls it when it starts,
/// before it serves, so no request sees a store being replaced. A database that cannot catch
/// up now keeps its store and its mark, and the node serves it as it is. Every database that is
/// behind is prepared in this one pass over the table, so one restart in place moves all of
/// them in. The pass starts with the default database, so a relay that stops answering is
/// asked about that one first.
pub(in crate::log_sync) async fn catch_up_at_start(host: &Arc<Host>) -> HashMap<String, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return HashMap::new();
    }
    let mut clients: std::collections::BTreeMap<String, (RelayClient, bool)> =
        std::collections::BTreeMap::new();
    let mut failures = HashMap::new();
    let mut databases = host.databases.all();
    databases.sort_by_key(|database| database.id != host.owned.default_id());
    for database in databases {
        if mutation_log::DatabaseId::from_hex(&database.id).is_err() {
            continue;
        }
        #[cfg(feature = "direct-r2-dev")]
        if crate::log_sync::direct_r2::public::drives(host, &database.id) {
            // Public direct-R2 replicas catch up through the read-only reader turn, not the relay.
            catch_up::settle(host, &database.id);
            continue;
        }
        let Some(base) = crate::log_sync::database_relay_url_by_id(host, &database.id) else {
            continue;
        };
        if !clients.contains_key(&base) {
            match RelayClient::for_host(host, &base) {
                Ok(client) => {
                    clients.insert(base.clone(), (client, true));
                }
                Err(error) => {
                    tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "the catch-up at start has no relay client");
                    failures.insert(database.id.clone(), error);
                    catch_up::settle(host, &database.id);
                    continue;
                }
            }
        }
        let Some((client, ask)) = clients.get_mut(&base) else {
            continue;
        };
        if let Err(error) = Box::pin(start(host, client, &database, ask)).await {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %error, "a database did not catch up at start");
            failures.insert(database.id.clone(), error);
        }
        catch_up::settle(host, &database.id);
    }
    failures
}

/// Fail closed on any database that still carries `Mark::Replacing` (or an unreadable mark)
/// after startup catch-up, including offline restarts when no relay client ran. A database
/// whose move was just scheduled by `hand_over` stays open for the immediate in-process
/// reopen loop; every other unadopted snapshot is evicted and shut down before serving.
pub(in crate::log_sync) async fn settle_replacing_at_start(
    host: &Host,
    failures: &HashMap<String, String>,
) {
    for database in host.databases.all() {
        match catch_up::is_replacing(&host.home, &database.id) {
            Ok(false) => {
                host.databases.release(&database.id);
            }
            Ok(true) if crate::snapshot_move::is_moving(&database.folder) => {}
            status => {
                let mark_error = status.err();
                let cause = failures
                    .get(&database.id)
                    .cloned()
                    .or(mark_error)
                    .unwrap_or_else(|| {
                        "the installed snapshot of this database was not adopted at startup"
                            .to_owned()
                    });
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    id = %database.id,
                    %cause,
                    "keeping database closed until snapshot adoption completes"
                );
                if let Some(evicted) = host.databases.evict_held(&database.id, cause) {
                    let _ = evicted.store.shutdown().await;
                }
            }
        }
    }
}
