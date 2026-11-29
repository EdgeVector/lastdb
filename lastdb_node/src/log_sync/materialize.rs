//! Apply VerifiedHistory LWW winners into FoldDB records.
//!
//! Mapping: history namespace = FoldDB schema name, record
//! key = primary hash key, value = UTF-8 JSON object of fields (empty value =
//! tombstone delete). Schema definitions come from signed `schema` entries.
//! The record writes live in `signed_history_materialize`. External file Puts
//! fetch the sealed blob through the same path personal sync uses.

use std::path::Path;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use mutation_log::VerifiedHistory;

use super::history_store::HistoryMap;
use super::materialize_files;
use super::relay::RelayClient;
use crate::host::owned::ResolvedStore;
use crate::host::Host;
use crate::personal_seal::Sealer;

/// What a sync step needs about one database: its id, home, and the FoldDB its winners land in.
pub(super) struct DatabaseCtx<'a> {
    pub(super) database_id: &'a str,
    pub(super) store: &'a FoldDB,
    pub(super) home: &'a Path,
}

/// The FoldDB holding `database_id`: the personal store or an owned sibling.
pub(crate) fn store_for(host: &Host, database_id: &str) -> Option<Arc<FoldDB>> {
    match host.owned.resolve(database_id) {
        Ok(ResolvedStore::Owner) => Some(Arc::clone(&host.db)),
        Ok(ResolvedStore::Owned(store)) => Some(store),
        Ok(ResolvedStore::Absent) | Err(_) => None,
    }
}

/// Materialize `database_id`'s history winners.
///
/// A shared database this node owns captures its own writes. Its history first
/// takes every entry the store committed, so no winner is older than the store,
/// and the winners are written as a replay, which the store does not capture:
/// they are signed already.
pub(super) async fn rematerialize(
    histories: &HistoryMap,
    database_id: &str,
    store: &FoldDB,
    home: &Path,
    client: Option<&RelayClient>,
    sealer: Option<&Sealer>,
) -> Result<(), String> {
    let runtime = store.db_ops().native_runtime();
    let now = Box::pin(rematerialize_now(
        histories,
        database_id,
        store,
        home,
        client,
        sealer,
    ));
    if !runtime.captures_accepted() {
        return now.await;
    }
    super::owned_capture::fold_committed(histories, home, database_id, &runtime)?;
    runtime.replay_accepted(now).await
}

async fn rematerialize_now(
    histories: &HistoryMap,
    database_id: &str,
    store: &FoldDB,
    home: &Path,
    client: Option<&RelayClient>,
    sealer: Option<&Sealer>,
) -> Result<(), String> {
    let history = histories.snapshot(database_id)?;
    if history.owner().is_some() {
        apply_history_records(store, &history, home, database_id, client, sealer).await?;
    }
    Ok(())
}

async fn apply_history_records(
    store: &FoldDB,
    history: &VerifiedHistory,
    home: &Path,
    database_id: &str,
    client: Option<&RelayClient>,
    sealer: Option<&Sealer>,
) -> Result<(), String> {
    signed_history_materialize::declare_history_schemas(store, history).await?;
    match (client, sealer) {
        (Some(client), Some(sealer)) => {
            apply_with_files(store, history, home, database_id, client, sealer).await?;
        }
        _ => {
            signed_history_materialize::apply_history(store, history).await?;
        }
    }
    Ok(())
}

async fn apply_with_files(
    store: &FoldDB,
    history: &VerifiedHistory,
    home: &Path,
    database_id: &str,
    client: &RelayClient,
    sealer: &Sealer,
) -> Result<(), String> {
    let mut winners: Vec<_> = history.records().iter().collect();
    winners.sort_by(|(key_a, rec_a), (key_b, rec_b)| {
        let pos_a = (
            rec_a.position.lamport,
            rec_a.position.node_key,
            rec_a.position.device_id,
        );
        let pos_b = (
            rec_b.position.lamport,
            rec_b.position.node_key,
            rec_b.position.device_id,
        );
        pos_b.cmp(&pos_a).then_with(|| key_a.cmp(key_b))
    });
    let ctx = materialize_files::FileApply {
        store,
        history,
        client,
        sealer,
        home,
        database_id,
    };
    for ((namespace, record_key), winner) in winners {
        materialize_files::apply_with_file(&ctx, namespace, record_key, winner).await?;
    }
    Ok(())
}
