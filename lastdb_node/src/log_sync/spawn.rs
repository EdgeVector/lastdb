//! Daemon sync loop: idle without relay URL; otherwise one turn for each database of the table.
//!
//! Each database keeps its own poll and retry deadline. A protocol upgrade refusal holds only that
//! database until the next daemon start or relay change. Its spool and error stay in place.
//! The turns of a round run side by side ([`round`]).

mod changed;
mod move_home;
mod retry;
mod round;
pub use changed::{note_write, sync_changed, sync_once, Versions};
use retry::Retries;
use round::{one_turn, Clients, Repeat};

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tracing::Instrument;

use crate::host::databases::{Database, NOT_ASKED};
use crate::host::Host;

use super::relay::RelayClient;
use super::wake;

const IDLE: Duration = Duration::from_secs(5);
const RETRY_BASE: Duration = Duration::from_secs(2);
const IDLE_POLL: Duration = Duration::from_secs(10 * 60);
/// How often a turn that is in flight looks at the stop flag.
const STOP_POLL: Duration = Duration::from_millis(50);

pub fn spawn(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    // The status names the snapshot and the sweep each database kept, before the first turn
    // runs.
    for database in host.databases.all() {
        if let Some(snapshot) = super::known_snapshot(&host.home, &database.id) {
            host.cloud_sync.record_snapshot(&database.id, snapshot);
        }
        if let Some(sweep) = super::last_sweep(&host.home, &database.id) {
            host.cloud_sync.record_sweep(&database.id, sweep);
        }
    }
    tokio::spawn(
        async move {
            let mut retries = Retries::default();
            let mut cached = Clients::new();
            let mut mover = move_home::Mover::default();
            while !shutdown.load(Ordering::Acquire) {
                // The stop signal ends a turn that is in flight. A turn that is dropped here stops at
                // an await, which is a state a crash can also leave: the entries that no relay answer
                // retired stay in the spool and go out after the next start, and a repeated append is
                // answered as a duplicate.
                let ended = tokio::select! {
                    biased;
                    () = stopped(&shutdown) => true,
                    () = async {
                        if Box::pin(mover.step(&host, &mut cached)).await {
                            tokio::time::sleep(RETRY_BASE).await;
                        } else {
                            one_round(&host, &mut retries, &mut cached).await;
                        }
                    } => false,
                };
                // A turn found a database behind what the relay kept, or enrollment connected an
                // uncaptured daemon: the node stops cleanly and starts again (`personal::catch_up`).
                if crate::soft_restart::requested() {
                    shutdown.store(true, Ordering::Release);
                }
                if ended {
                    crate::shutdown::stage_since_stop("sync loop stopped, since the stop signal");
                    break;
                }
            }
            // A snapshot that is still uploading stops here, and the next start takes it again.
            super::personal::stop_snapshot_lane().await;
        }
        .in_current_span(),
    )
}

/// Resolves once the stop flag or a soft-restart request is set.
async fn stopped(shutdown: &AtomicBool) {
    while !shutdown.load(Ordering::Acquire) && !crate::soft_restart::requested() {
        tokio::time::sleep(STOP_POLL).await;
    }
}

fn active_relay_urls(host: &Host) -> BTreeSet<String> {
    let mut urls = BTreeSet::new();
    if let Some(base) = host.relay_base_url() {
        urls.insert(base);
    }
    for entry in host.owned.rows() {
        if let Some(url) = super::database_relay_url(host, &entry) {
            urls.insert(url);
        }
    }
    urls
}

fn note_unconnected_waiting(host: &Host) {
    for waiting in host.databases.waiting() {
        if waiting.error == NOT_ASKED
            && super::database_relay_url_by_id(host, &waiting.id).is_none()
        {
            host.databases.still_waits(
                &waiting.id,
                "waiting for the relay: cloud sync is not connected".to_owned(),
            );
        }
    }
}

/// One round of the loop: a turn and its pause, or the idle wait when no database has a relay.
async fn one_round(host: &Arc<Host>, retries: &mut Retries, cached: &mut Clients) {
    if crate::soft_restart::requested()
        || host
            .cloud_sync
            .wake_or_restart_if_uncaptured(host, host.has_open_uncaptured_owned())
    {
        return;
    }
    if !crate::cloud::sync_enabled(&host.home) {
        cached.clear();
        retries.clear_timers();
        super::personal::stop_snapshot_lanes_for_home(&host.home).await;
        wake::pause_while_off(&host.home).await;
        return;
    }
    note_unconnected_waiting(host);
    let urls = active_relay_urls(host);
    if urls.is_empty() {
        cached.clear();
        retries.clear_all();
        let _ = wake::consume_wake(&host.home);
        if crate::soft_restart::requested() {
            return;
        }
        tracing::trace!(
            target: "lastdbd::log_sync",
            "no relay URL configured; signed-log sync idle"
        );
        wake::pause_unless_wake(&host.home, IDLE).await;
    } else {
        run_turn_and_pause(host, &urls, retries, cached).await;
    }
}

/// What the loop knows of one database around its turn.
struct Seen {
    database: Arc<Database>,
    was_pending: bool,
    head: u64,
    acked: u64,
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
        }
    }

    /// True when the database has work for the next turn that the pause must not delay: its
    /// turn was clean, it still has work, and the work is new or moved. Work that neither
    /// moved nor grew waits for the pause, so a database that cannot send does not spin the
    /// loop.
    fn ready(&self, host: &Host) -> bool {
        let (head, acked) = spool(&self.database);
        super::personal::pending(host, &self.database)
            && (!self.was_pending || acked > self.acked || head > self.head)
    }

    /// True when local spool or request work actually moved during this turn.
    fn progressed(&self, host: &Host) -> bool {
        let (head, acked) = spool(&self.database);
        acked > self.acked
            || head > self.head
            || (self.was_pending && !super::personal::pending(host, &self.database))
    }
}

async fn run_turn_and_pause(
    host: &Arc<Host>,
    urls: &BTreeSet<String>,
    retries: &mut Retries,
    cached: &mut Clients,
) {
    round::take_wakes(host, retries);
    if crate::soft_restart::requested() {
        return;
    }
    cached.retain(|url, _| urls.contains(url));
    // No turn runs between rounds, so nothing else holds a client.
    for client in cached.values_mut().filter_map(Arc::get_mut) {
        client.refresh_usage(host);
    }
    if crate::soft_restart::requested() {
        return;
    }
    host.cloud_sync.clear_turn_error();
    retries.begin_round(host);
    one_turn(host, cached, retries, &BTreeSet::new(), Repeat::Yes).await;
    if !crate::soft_restart::requested() {
        let pause = host.cloud_sync.billing_pause(retries.pause());
        wake::pause_unless_wake(&host.home, pause).await;
    }
}

async fn open_waiting_databases(host: &Arc<Host>, retries: &mut Retries) {
    // A database that waits for its creation opens when the relay gives it. Its turn runs below.
    // A received database that leaves the relay log changes to Direct Sync here, while no turn
    // runs.
    let mut ids: Vec<String> = host.databases.waiting().into_iter().map(|w| w.id).collect();
    let open = host.databases.all().into_iter().map(|open| open.id.clone());
    ids.extend(open.filter(|id| super::direct_r2::share::to_open(host, id).is_some()));
    for id in ids {
        if crate::soft_restart::requested() {
            return;
        }
        let base = super::database_relay_url_by_id(host, &id);
        retries.select_database(&id, base.as_deref());
        if base.is_none() || !retries.due(&id) {
            continue;
        }
        let Some(_admitted) = crate::prepare_stop::admit() else {
            continue;
        };
        match Box::pin(super::waiting::open_waiting(host, &id)).await {
            super::Waited::Waits => retries.back_off_waiting(&id),
            super::Waited::NeedsUpgrade => retries.hold(&id),
            super::Waited::Open => retries.settled(&id),
            super::Waited::Failed(_) => {}
        }
    }
}

fn database_is_owned(host: &Host, database_id: &str) -> bool {
    if let Some(author) = crate::database_author::of(&host.home, database_id) {
        return author.writes_directly();
    }
    host.owned
        .row_of(database_id)
        .is_some_and(|row| matches!(row.read_key, crate::host::owned::ReadKey::Derived))
}

fn client_for_base(
    host: &Host,
    cached: &mut Clients,
    base: &str,
) -> Result<Arc<RelayClient>, String> {
    if let Some(client) = cached.get(base) {
        return Ok(Arc::clone(client));
    }
    let mut client = RelayClient::for_host(host, base)?;
    client.refresh_usage(host);
    let client = Arc::new(client);
    cached.insert(base.to_owned(), Arc::clone(&client));
    Ok(client)
}
