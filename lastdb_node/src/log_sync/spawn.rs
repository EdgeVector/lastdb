//! Daemon sync loop: idle without relay URL; otherwise one turn for each database of the table.
//!
//! Each database keeps its own poll and retry deadline. A protocol upgrade refusal holds only that
//! database until the next daemon start or relay change. Its spool and error stay in place.

mod retry;
use retry::Retries;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
        if let Some(reclaim) = super::last_reclaim(&host.home, &database.id) {
            host.cloud_sync.record_reclaim(&database.id, reclaim);
        }
    }
    tokio::spawn(
        async move {
            let mut retries = Retries::default();
            let mut cached: BTreeMap<String, RelayClient> = BTreeMap::new();
            while !shutdown.load(Ordering::Acquire) {
                // The stop signal ends a turn that is in flight. A turn that is dropped here stops at
                // an await, which is a state a crash can also leave: the entries that no relay answer
                // retired stay in the spool and go out after the next start, and a repeated append is
                // answered as a duplicate.
                let ended = tokio::select! {
                    biased;
                    () = stopped(&shutdown) => true,
                    () = one_round(&host, &mut retries, &mut cached) => false,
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

/// One sync turn for every database, with no pause. The embedded node calls
/// this. The daemon loop does not.
pub async fn sync_once(host: &Arc<Host>) {
    let mut retries = Retries::default();
    let mut cached = BTreeMap::new();
    one_turn(host, &mut cached, &mut retries, &BTreeSet::new()).await;
}

/// The longest an embedded node skips the turn of a database whose relay version did not move.
/// A full turn after this renews grants and reads the inbox even when nothing changed.
const UNCHANGED_SKIP: Duration = Duration::from_secs(5 * 60);

/// What an embedded node keeps between its sync turns for `log.changed`.
#[derive(Default)]
pub struct Versions {
    /// The relay revision each relay URL announced on the last turn.
    revisions: BTreeMap<String, u32>,
    /// The relay version of each database before its last clean turn, and when that turn ran.
    seen: BTreeMap<String, (String, Instant)>,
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
    let skip: BTreeSet<String> = host
        .databases
        .all()
        .into_iter()
        .filter(|database| {
            let Some(Some(version)) = observed.get(&database.id) else {
                return false;
            };
            versions.seen.get(&database.id).is_some_and(|(seen, at)| {
                seen == version && now.duration_since(*at) < UNCHANGED_SKIP
            }) && !super::personal::pending(host, database)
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
            Some(Some(version)) => {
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
        let Some(base) = super::database_relay_url_by_id(host, &database.id) else {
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
async fn one_round(
    host: &Arc<Host>,
    retries: &mut Retries,
    cached: &mut BTreeMap<String, RelayClient>,
) {
    if crate::soft_restart::requested()
        || host
            .cloud_sync
            .wake_or_restart_if_uncaptured(host, host.has_open_uncaptured_owned())
    {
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
    cached: &mut BTreeMap<String, RelayClient>,
) {
    match wake::consume_wake(&host.home) {
        wake::Wake::Explicit => retries.clear_timers(),
        wake::Wake::Databases { work, reset } => {
            retries.wake_polls(&work);
            retries.reset_databases(&reset);
        }
        wake::Wake::None => {}
    }
    if crate::soft_restart::requested() {
        return;
    }
    cached.retain(|url, _| urls.contains(url));
    for client in cached.values_mut() {
        client.refresh_usage(host);
    }
    if crate::soft_restart::requested() {
        return;
    }
    host.cloud_sync.clear_turn_error();
    retries.begin_round(host);
    one_turn(host, cached, retries, &BTreeSet::new()).await;
    if !crate::soft_restart::requested() {
        wake::pause_unless_wake(&host.home, retries.pause()).await;
    }
}

async fn open_waiting_databases(host: &Arc<Host>, retries: &mut Retries) {
    // A database that waits for its birth opens when the relay gives it. Its turn runs below.
    for waiting in host.databases.waiting() {
        if crate::soft_restart::requested() {
            return;
        }
        let base = super::database_relay_url_by_id(host, &waiting.id);
        retries.select_database(&waiting.id, base.as_deref());
        if base.is_none() || !retries.due(&waiting.id) {
            continue;
        }
        let Some(_admitted) = crate::prepare_stop::admit() else {
            continue;
        };
        match Box::pin(super::waiting::open_waiting(host, &waiting.id)).await {
            super::Waited::Waits => retries.back_off_waiting(&waiting.id),
            super::Waited::NeedsUpgrade => retries.hold(&waiting.id),
            super::Waited::Open | super::Waited::Failed(_) => {}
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

/// One turn of every open database that has a resolved relay URL, the default database first.
/// Uncaptured personal databases on accountless nodes resolve no relay URL and are skipped.
/// `skip` names databases whose turn does not run (the daemon passes none). Returns the
/// databases whose turn ran clean.
async fn one_turn(
    host: &Arc<Host>,
    cached: &mut BTreeMap<String, RelayClient>,
    retries: &mut Retries,
    skip: &BTreeSet<String>,
) -> Vec<String> {
    let mut ran = Vec::new();
    open_waiting_databases(host, retries).await;
    let home_base = host.relay_base_url();
    let mut databases = host.databases.all();
    databases.sort_by_key(|database| database.id != host.owned.default_id());
    for database in databases {
        if crate::soft_restart::requested() {
            return ran;
        }
        if skip.contains(&database.id) {
            continue;
        }
        let base = super::database_relay_url_by_id(host, &database.id);
        retries.select_database(&database.id, base.as_deref());
        let Some(base) = base else {
            continue;
        };
        if !host.databases.is_serving(&database)
            || !retries.due(&database.id)
            || mutation_log::DatabaseId::from_hex(&database.id).is_err()
        {
            continue;
        }
        let owned = database_is_owned(host, &database.id);
        let client = match client_for_base(host, cached, &base) {
            Ok(client) => client,
            Err(err) => {
                tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %err, "sync turn failed");
                if home_base.as_deref() == Some(base.as_str()) {
                    host.cloud_sync.record_error(err.clone());
                }
                host.cloud_sync.record_turn(&database.id, Some(err), owned);
                retries.back_off_transient(&database.id);
                continue;
            }
        };
        let fast_proof = retry::fast_proof_relay(&base);
        let id = database.id.clone();
        if run_database_turn(host, client, database, retries, fast_proof, owned).await {
            ran.push(id);
        }
    }
    if let Some(revision) = announced_revision(host, cached) {
        host.cloud_sync.record_relay_revision(revision);
    }
    ran
}

fn client_for_base<'a>(
    host: &Host,
    cached: &'a mut BTreeMap<String, RelayClient>,
    base: &str,
) -> Result<&'a RelayClient, String> {
    if !cached.contains_key(base) {
        let mut client = RelayClient::for_host(host, base)?;
        client.refresh_usage(host);
        cached.insert(base.to_owned(), client);
    }
    cached
        .get(base)
        .ok_or_else(|| "relay client unavailable".to_owned())
}

fn announced_revision(host: &Host, cached: &BTreeMap<String, RelayClient>) -> Option<u32> {
    if let Some(home_base) = host.relay_base_url() {
        if let Some(rev) = cached
            .get(&home_base)
            .and_then(RelayClient::announced_revision)
        {
            return Some(rev);
        }
    }
    cached.values().find_map(RelayClient::announced_revision)
}

async fn run_database_turn(
    host: &Arc<Host>,
    client: &RelayClient,
    database: Arc<Database>,
    retries: &mut Retries,
    fast_proof: bool,
    owned: bool,
) -> bool {
    let one = Seen::before(host, database);
    let id = one.database.id.as_str();
    let turn = Box::pin(super::personal::turn(host, client, &one.database)).await;
    let permanent = client.take_permanent(id);
    if let Some(reason) = client.take_upgrade(id) {
        retries.hold(id);
        tracing::warn!(target: "lastdbd::log_sync", %id, %reason, "sync paused for this database");
        host.cloud_sync.record_turn(id, Some(reason), owned);
        return false;
    }
    match turn {
        Ok(outcome) => {
            one.database.set_shared(outcome.shared);
            let checked_at = Instant::now();
            let plan = retry::PollPlan {
                checked_at,
                immediate: one.ready(host),
                fast_proof,
                had_activity: outcome.received || one.progressed(host),
                read_active: one.database.read_active(checked_at),
                last_read: one.database.last_read(),
                shared: outcome.shared,
                has_active_submitters: outcome.has_active_submitters,
                has_pending_proposals: outcome.has_pending_proposals,
                due_after: retry::next_due_after(outcome.renewal_at_ms, outcome.inbox_due_at_ms),
            };
            retries.poll_after(id, &plan);
            host.cloud_sync.record_turn(id, None, owned);
            true
        }
        Err(err) => {
            if let Some(status) = permanent {
                let wait = retries.back_off_permanent(id, status);
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %id,
                    status,
                    retry_after_secs = wait.as_secs(),
                    %err,
                    "relay permanently refused a sync request; backing off this database"
                );
            } else {
                let wait = retries.back_off_transient(id);
                if super::personal::waits_for_first_snapshot(&err) {
                    tracing::debug!(target: "lastdbd::log_sync", %id, %err, "a database waits for its first snapshot");
                } else {
                    tracing::warn!(
                        target: "lastdbd::log_sync",
                        %id,
                        retry_after_secs = wait.as_secs(),
                        %err,
                        "the sync turn of a database failed; the others run"
                    );
                }
            }
            host.cloud_sync
                .record_turn(id, Some(super::personal::normalize_error(&err)), owned);
            false
        }
    }
}
