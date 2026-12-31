//! One relay turn of every database, for the embedded node.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{one_turn, Clients, Repeat, Retries};
use crate::host::Host;
use crate::log_sync::sync_report::Ended;

/// One sync turn for every database, with no pause. The daemon loop does not call this.
pub(crate) async fn sync_once(host: &Arc<Host>) -> BTreeMap<String, Ended> {
    if !crate::cloud::sync_enabled(&host.home) {
        return BTreeMap::new();
    }
    let mut retries = Retries::default();
    let mut cached = Clients::new();
    let skip = BTreeSet::new();
    let clean = one_turn(host, &mut cached, &mut retries, &skip, Repeat::No).await;
    let status = host.cloud_sync.snapshot(true);
    let synced =
        host.databases.all().into_iter().filter(|database| {
            crate::log_sync::database_relay_url_by_id(host, &database.id).is_some()
        });
    let waiting = host.databases.waiting().into_iter();
    let waiting = waiting.map(|row| (row.id, Ended::failed(&row.error)));
    synced
        .map(|database| {
            let id = database.id.clone();
            let error = status
                .databases
                .get(&id)
                .and_then(|row| row.last_turn_error.as_deref());
            let ended = match error {
                Some(error) if !clean.contains(&id) => Ended::failed(error),
                _ => Ended::clean(!clean.contains(&id), false),
            };
            (id, ended)
        })
        .chain(waiting)
        .collect()
}
