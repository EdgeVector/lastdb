//! Reconcile quiet shared databases by relay. A version is only a hint:
//! missing, failed, changed and first observations require the normal turn.

use std::collections::BTreeMap;
use std::time::Instant;

use super::{client_for_base, RelayClient, Retries};
use crate::host::Host;
use crate::log_sync::{database_relay_url_by_id, personal};

/// Return versions observed *before* a full turn. The caller remembers them
/// only for clean turns. A concurrent remote append therefore cannot be lost.
pub(super) async fn reconcile(
    host: &Host,
    cached: &mut BTreeMap<String, RelayClient>,
    retries: &mut Retries,
) -> BTreeMap<String, String> {
    let now = Instant::now();
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for db in host.databases.all() {
        if !retries.batch_ready(&db.id, now)
            || !host.databases.is_serving(&db)
            || personal::pending(host, &db)
        {
            continue;
        }
        let Some(base) = database_relay_url_by_id(host, &db.id) else {
            continue;
        };
        retries.select_database(&db.id, Some(&base));
        if retries.batch_ready(&db.id, now) {
            groups.entry(base).or_default().push(db.id.clone());
        }
    }

    let mut versions = BTreeMap::new();
    for (base, mut ids) in groups {
        if ids.len() < 2 || !ids.iter().any(|id| retries.due(id)) {
            continue;
        }
        let Ok(client) = client_for_base(host, cached, &base) else {
            continue;
        };
        ids.sort();
        for chunk in ids.chunks(relay_protocol::MAX_CHANGED_DATABASES) {
            if chunk.len() < 2 {
                continue;
            }
            let Ok(observed) = client.changed(chunk).await else {
                // An optional batch probe cannot impose a protocol hold on
                // the first database. Its own full turn handles refusals.
                let _ = client.take_upgrade(&chunk[0]);
                let _ = client.take_permanent(&chunk[0]);
                continue;
            };
            for (id, version) in observed {
                let Some(version) = version else {
                    continue;
                };
                if host.databases.get(&id).is_some_and(|db| {
                    host.databases.is_serving(&db) && !personal::pending(host, &db)
                }) && !retries.unchanged(&id, &version)
                {
                    versions.insert(id, version);
                }
            }
        }
    }
    versions
}
