//! `log.changed` for the embedded node: skip the turn of a database the relay reports unchanged.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{client_for_base, one_turn, Retries};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// The longest an embedded node skips the turn of a database whose relay version did not move.
/// A full turn after this renews grants and reads the inbox even when nothing changed.
const UNCHANGED_SKIP: Duration = Duration::from_secs(5 * 60);

/// What an embedded node keeps between its sync turns for `log.changed`.
#[derive(Default)]
pub struct Versions {
    /// The relay revision each relay URL announced on the last turn.
    revisions: BTreeMap<String, u32>,
    /// The relay version of each database before its last clean turn, when that turn ran, and
    /// the spool head before it. The turn itself can move the head (it incorporates and uploads),
    /// so the head is read with the version, before the turn.
    seen: BTreeMap<String, (String, Instant, u64)>,
}

/// One sync turn like [`sync_once`], for an embedded node that keeps `versions` between turns.
/// Where the relay serves `log.changed`, one request asks the version of every database, and a
/// database whose version did not move since its last clean turn, with no local work, skips its
/// turn for up to [`UNCHANGED_SKIP`]. A relay that does not serve it gets the normal turn for
/// every database.
///
/// Returns the databases whose turn ran: the ones that may have changed.
pub async fn sync_changed(host: &Arc<Host>, versions: &mut Versions) -> Vec<String> {
    let mut retries = Retries::default();
    let mut cached = BTreeMap::new();
    let observed = observe_versions(host, &mut cached, versions).await;
    let now = Instant::now();
    let heads: BTreeMap<String, u64> = host
        .databases
        .all()
        .into_iter()
        .map(|database| (database.id.clone(), super::spool(&database).0))
        .collect();
    let skip: BTreeSet<String> = host
        .databases
        .all()
        .into_iter()
        .filter(|database| {
            let Some(Some(version)) = observed.get(&database.id) else {
                return false;
            };
            // A local write since the last clean turn moves the spool head, so the turn runs
            // whatever else the pending check reports.
            let head = heads.get(&database.id).copied().unwrap_or_default();
            versions
                .seen
                .get(&database.id)
                .is_some_and(|(seen, at, before)| {
                    seen == version && now.duration_since(*at) < UNCHANGED_SKIP && head == *before
                })
                && !crate::log_sync::personal::pending(host, database)
        })
        .map(|database| database.id.clone())
        .collect();
    let ran = one_turn(host, &mut cached, &mut retries, &skip).await;
    for (base, client) in &cached {
        if let Some(revision) = client.announced_revision() {
            versions.revisions.insert(base.clone(), revision);
        }
    }
    for id in &ran {
        match (observed.get(id), heads.get(id)) {
            (Some(Some(version)), Some(head)) => {
                versions
                    .seen
                    .insert(id.clone(), (version.clone(), now, *head));
            }
            _ => {
                versions.seen.remove(id);
            }
        }
    }
    ran
}

/// The relay version of each serving database, from one `log.changed` request for each relay
/// URL that announced the feature on an earlier turn (at most 64 databases each). A database
/// with no answer is absent; one the relay gave no version is `None`.
async fn observe_versions(
    host: &Arc<Host>,
    cached: &mut BTreeMap<String, RelayClient>,
    versions: &Versions,
) -> BTreeMap<String, Option<String>> {
    let mut by_base: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for database in host.databases.all() {
        if !host.databases.is_serving(&database)
            || mutation_log::DatabaseId::from_hex(&database.id).is_err()
        {
            continue;
        }
        let Some(base) = crate::log_sync::database_relay_url_by_id(host, &database.id) else {
            continue;
        };
        let served = versions.revisions.get(&base).is_some_and(|revision| {
            relay_protocol::supports(Some(*revision), relay_protocol::Feature::ChangedDatabases)
        });
        if served {
            by_base.entry(base).or_default().push(database.id.clone());
        }
    }
    let mut observed = BTreeMap::new();
    for (base, ids) in by_base {
        let Ok(client) = client_for_base(host, cached, &base) else {
            continue;
        };
        for chunk in ids.chunks(relay_protocol::MAX_CHANGED_DATABASES) {
            match client.changed(chunk).await {
                Ok(answer) => observed.extend(answer),
                Err(err) => {
                    tracing::debug!(target: "lastdbd::log_sync", %base, %err, "log.changed failed; every database runs its turn");
                }
            }
        }
    }
    observed
}
