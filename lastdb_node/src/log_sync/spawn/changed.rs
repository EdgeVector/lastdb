//! `log.changed` for the embedded node: skip the turn of a database the relay reports unchanged.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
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
    /// The relay's answer for each database before its last clean turn, and when that turn ran.
    /// No version (a database the caller may not read yet, such as a new empty one) is an answer
    /// too: the same answer twice is no change.
    seen: BTreeMap<String, (Option<String>, Instant)>,
}

/// The databases of each home that this process wrote since that home's last turn began.
static WRITTEN: LazyLock<Mutex<BTreeSet<(PathBuf, String)>>> = LazyLock::new(Mutex::default);

/// Record that this process wrote to `database_id` of the home `home`, so the next
/// [`sync_changed`] runs its turn and sends the write at once. The spool head is no signal for
/// this: a turn moves it too.
pub fn note_write(home: &Path, database_id: &str) {
    WRITTEN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert((home.to_path_buf(), database_id.to_owned()));
}

/// The databases of `home` written since the last call, and clear them.
fn take_written(home: &Path) -> BTreeSet<String> {
    let mut written = WRITTEN.lock().unwrap_or_else(PoisonError::into_inner);
    written
        .extract_if(.., |(h, _)| h == home)
        .map(|(_, id)| id)
        .collect()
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
    let written = take_written(&host.home);
    let skip: BTreeSet<String> = host
        .databases
        .all()
        .into_iter()
        .filter(|database| {
            let Some(version) = observed.get(&database.id) else {
                return false;
            };
            !written.contains(&database.id)
                && versions.seen.get(&database.id).is_some_and(|(seen, at)| {
                    seen == version && now.duration_since(*at) < UNCHANGED_SKIP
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
        match observed.get(id) {
            Some(version) => {
                versions.seen.insert(id.clone(), (version.clone(), now));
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
