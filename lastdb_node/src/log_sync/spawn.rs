//! Daemon sync loop: idle without relay URL; otherwise one turn for each database of the table.
//!
//! One loop runs the one turn (`personal::turn`) for every open database. One error policy
//! holds for all of them: a failed turn of one database does not stop the turns of the
//! others, it is recorded in the status of that database (`cloud_sync.databases.<id>`), and
//! the loop then waits the full pause before the next turn, so a relay that refuses is not
//! asked again at the rate of the writes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tracing::Instrument;

use crate::host::databases::Database;
use crate::host::Host;

use super::relay::RelayClient;
use super::wake;

const IDLE: Duration = Duration::from_secs(5);
const ACTIVE: Duration = Duration::from_secs(2);

pub fn spawn(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    // The status names the snapshot and the sweep each database kept, before the first turn
    // runs.
    for database in host.databases.all() {
        if let Some(snapshot) = super::known_snapshot(&host.home, &database.id) {
            host.cloud_sync.record_snapshot(&database.id, snapshot);
        }
        if let Some(reclaim) = super::last_reclaim(&host.home, &database.id) {
            host.cloud_sync.record_reclaim(&database.id, reclaim);
        }
    }
    tokio::spawn(
        async move {
            while !shutdown.load(Ordering::Acquire) {
                match crate::cloud::relay_base_url(&host.home) {
                    None => {
                        let _ = wake::consume_wake(&host.home);
                        tracing::trace!(
                            target: "lastdbd::log_sync",
                            "no relay URL configured; signed-log sync idle"
                        );
                        tokio::time::sleep(IDLE).await;
                    }
                    Some(base) => run_turn_and_pause(&host, &base).await,
                }
                // A turn found a database behind what the relay kept: the node stops cleanly
                // and starts again, and the start catches it up (`personal::catch_up`).
                if crate::soft_restart::requested() {
                    shutdown.store(true, Ordering::Release);
                }
            }
            // A snapshot that is still uploading stops here, and the next start takes it again.
            super::personal::stop_snapshot_lane().await;
        }
        .in_current_span(),
    )
}

/// What the loop knows of one database around its turn.
struct Seen {
    database: Arc<Database>,
    was_pending: bool,
    head: u64,
    acked: u64,
    clean: bool,
}

fn spool(database: &Database) -> (u64, u64) {
    let status = database.store.db_ops().native_runtime().accepted_status();
    (status.head, status.acked)
}

impl Seen {
    fn before(host: &Host, database: Arc<Database>) -> Self {
        let (head, acked) = spool(&database);
        Self {
            was_pending: super::personal::pending(host, &database),
            database,
            head,
            acked,
            clean: false,
        }
    }

    /// True when the database has work for the next turn that the pause must not delay: its
    /// turn was clean, it still has work, and the work is new or moved. Work that neither
    /// moved nor grew waits for the pause, so a database that cannot send does not spin the
    /// loop.
    fn ready(&self, host: &Host) -> bool {
        let (head, acked) = spool(&self.database);
        self.clean
            && super::personal::pending(host, &self.database)
            && (!self.was_pending || acked > self.acked || head > self.head)
    }
}

async fn run_turn_and_pause(host: &Arc<Host>, base: &str) {
    let _ = wake::consume_wake(&host.home);
    let client = match RelayClient::for_host(host, base) {
        Ok(client) => client,
        Err(err) => {
            tracing::warn!(target: "lastdbd::log_sync", %err, "sync turn failed");
            host.cloud_sync.record_error(err);
            tokio::time::sleep(ACTIVE).await;
            return;
        }
    };
    host.cloud_sync.clear_turn_error();
    let seen = one_turn(host, &client).await;
    if seen.iter().any(|seen| !seen.clean) {
        // Keep the full ACTIVE backoff on errors so 4xx/429 cannot spin when authors keep
        // writing wake markers.
        tokio::time::sleep(ACTIVE).await;
        return;
    }
    if seen.iter().any(|seen| seen.ready(host)) {
        wake::wake_loop();
    }
    wake::pause_unless_wake(&host.home, ACTIVE).await;
}

/// One turn of every open database of the table, the default database first. A database
/// whose store is not open runs no turn: `/api/status` names it.
async fn one_turn(host: &Arc<Host>, client: &RelayClient) -> Vec<Seen> {
    // A database that waits for its birth opens when the relay gives it. Its turn runs below.
    super::waiting::open_all_waiting(host).await;
    let mut databases = host.databases.all();
    databases.sort_by_key(|database| database.id != host.owned.default_id());
    let mut seen = Vec::with_capacity(databases.len());
    for database in databases {
        if mutation_log::DatabaseId::from_hex(&database.id).is_err() {
            continue;
        }
        let mut one = Seen::before(host, database);
        let id = one.database.id.clone();
        let id = id.as_str();
        match Box::pin(super::personal::turn(host, client, &one.database)).await {
            Ok(()) => {
                one.clean = true;
                host.cloud_sync.record_turn(id, None);
            }
            Err(err) => {
                if super::personal::waits_for_first_snapshot(&err) {
                    tracing::debug!(target: "lastdbd::log_sync", %id, %err, "a database waits for its first snapshot");
                } else {
                    tracing::warn!(target: "lastdbd::log_sync", %id, %err, "the sync turn of a database failed; the others run");
                }
                host.cloud_sync
                    .record_turn(id, Some(super::personal::normalize_error(&err)));
            }
        }
        seen.push(one);
    }
    if let Some(revision) = client.announced_revision() {
        host.cloud_sync.record_relay_revision(revision);
    }
    seen
}
