//! One round of the sync loop: a turn of every database that is due, side by side.
//!
//! A turn holds the lock of its own database only, and a sweep or a long read can take minutes.
//! The turns of a round therefore run together, and a database that gets new work while the
//! turn of another still runs starts its next turn at once.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::FuturesUnordered;
use futures::StreamExt;

use super::retry::{self, Retries};
use super::{client_for_base, database_is_owned, open_waiting_databases, Seen};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::personal::{self, TurnOutcome};
use crate::log_sync::relay::RelayClient;
use crate::log_sync::wake;

/// The client of each relay URL.
pub(super) type Clients = BTreeMap<String, Arc<RelayClient>>;

/// Turns that run at once. Each can hold a page of a log and its files in memory.
const TURNS_AT_ONCE: usize = 4;
/// The shortest wait, while a turn runs, before the deadlines of the others are looked at again.
/// A wake ends it early.
const RECHECK: Duration = Duration::from_secs(1);

/// Whether a database can have a second turn while the turn of another runs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Repeat {
    /// The daemon loop: work that arrives does not wait for the slowest turn of the round.
    Yes,
    /// An embedded node asks for exactly one turn of each database.
    #[cfg(feature = "embedded")]
    No,
}

/// A turn that ended, with what the loop needs to plan the next one.
struct Ended {
    seen: Seen,
    client: Arc<RelayClient>,
    fast_proof: bool,
    owned: bool,
    turn: Result<TurnOutcome, String>,
}

type Running = FuturesUnordered<Pin<Box<dyn Future<Output = Ended> + Send>>>;

/// The wakes of databases whose turn still runs. The end of a turn sets a new deadline, so they
/// apply after it.
#[derive(Default)]
struct Held {
    work: HashSet<String>,
    reset: HashSet<String>,
    /// A wake ended backoffs. The databases that wait to open are asked again after the round.
    open: bool,
}

/// Take the pending wakes: the deadlines they end are due now.
pub(super) fn take_wakes(host: &Host, retries: &mut Retries) {
    take_wakes_beside(host, retries, &BTreeSet::new(), &mut Held::default());
}

/// Take the pending wakes, and keep those of the databases in `busy` in `held`.
fn take_wakes_beside(host: &Host, retries: &mut Retries, busy: &BTreeSet<String>, held: &mut Held) {
    match wake::consume_wake(&host.home) {
        wake::Wake::Explicit => {
            retries.clear_timers();
            host.cloud_sync.refresh_billing_now();
            held.reset.extend(busy.iter().cloned());
            held.open = true;
        }
        wake::Wake::Databases { work, reset, .. } => {
            retries.wake_polls(&work);
            retries.reset_databases(&reset);
            held.open |= !reset.is_empty();
            held.work
                .extend(work.into_iter().filter(|id| busy.contains(id)));
            held.reset
                .extend(reset.into_iter().filter(|id| busy.contains(id)));
        }
        wake::Wake::None => {}
    }
}

/// One turn of every open database that has a resolved relay URL, the default database first.
/// Uncaptured personal databases on accountless nodes resolve no relay URL and are skipped.
/// The round ends when the turns it began with have ended, and those started meanwhile.
/// Returns the databases that had a clean turn and have no work left.
pub(super) async fn one_turn(
    host: &Arc<Host>,
    cached: &mut Clients,
    retries: &mut Retries,
    skip: &BTreeSet<String>,
    repeat: Repeat,
) -> Vec<String> {
    let mut ran = Vec::new();
    open_waiting_databases(host, retries).await;
    let mut running = Running::new();
    let mut busy = BTreeSet::new();
    let mut held = Held::default();
    let mut waiting = due_databases(host, retries, skip);
    // The databases of the first pass whose turn has not ended.
    let mut first: BTreeSet<String> = waiting.iter().map(|one| one.id.clone()).collect();
    loop {
        if stopping(host) {
            waiting.clear();
            first.clear();
        }
        while running.len() < TURNS_AT_ONCE && !waiting.is_empty() {
            let database = waiting.remove(0);
            let id = database.id.clone();
            if let Some(turn) = start(host, cached, retries, database) {
                busy.insert(id);
                running.push(turn);
            } else {
                first.remove(&id);
            }
        }
        if running.is_empty() {
            break;
        }
        // More can start only while a turn of the first pass runs, so that a round ends.
        let more = repeat == Repeat::Yes && !first.is_empty() && running.len() < TURNS_AT_ONCE;
        let ended = if more {
            let limit = retries.pause_without(&busy).max(RECHECK);
            tokio::select! {
                ended = running.next() => ended,
                () = wake::pause_unless_wake(&host.home, limit) => None,
            }
        } else {
            running.next().await
        };
        if let Some(ended) = ended {
            let id = ended.seen.database.id.clone();
            busy.remove(&id);
            first.remove(&id);
            let clean = finish(host, retries, ended);
            retries.wake_polls(&held.work.take(&id).into_iter().collect());
            // Signalled again and not applied here: a database without a deadline does not end
            // the pause after the round, a pending wake does.
            if held.reset.remove(&id) {
                wake::wake_retry_database(&id);
            }
            if clean && !ran.contains(&id) {
                ran.push(id);
            }
        }
        if repeat == Repeat::Yes && !first.is_empty() && !stopping(host) {
            take_wakes_beside(host, retries, &busy, &mut held);
            retries.begin_round(host);
            // What the first pass has not started yet keeps its place before a second turn.
            for database in due_databases(host, retries, skip) {
                let id = &database.id;
                if !busy.contains(id) && !waiting.iter().any(|one| one.id == *id) {
                    waiting.push(database);
                }
            }
        }
    }
    if held.open {
        for waiting in host.databases.waiting() {
            wake::wake_retry_database(&waiting.id);
        }
    }
    if let Some(base) = host.relay_base_url() {
        if host.cloud_sync.recheck_billing(&base).await == Some(Duration::ZERO) {
            wake::wake_retry_now();
        }
    }
    ran
}

fn stopping(host: &Host) -> bool {
    crate::soft_restart::requested() || !crate::cloud::sync_enabled(&host.home)
}

/// The databases whose turn is due, the default database first.
fn due_databases(
    host: &Host,
    retries: &mut Retries,
    skip: &BTreeSet<String>,
) -> Vec<Arc<Database>> {
    let mut databases = host.databases.all();
    databases.sort_by_key(|database| database.id != host.owned.default_id());
    databases.retain(|database| {
        let base = crate::log_sync::database_relay_url_by_id(host, &database.id);
        retries.select_database(&database.id, base.as_deref());
        base.is_some()
            && host.databases.is_serving(database)
            && retries.due(&database.id)
            && !skip.contains(&database.id)
            && mutation_log::DatabaseId::from_hex(&database.id).is_ok()
    });
    databases
}

/// The turn of `database`, not polled yet. `None` when it has no relay client, which backs it off.
fn start(
    host: &Arc<Host>,
    cached: &mut Clients,
    retries: &mut Retries,
    database: Arc<Database>,
) -> Option<Pin<Box<dyn Future<Output = Ended> + Send>>> {
    let base = crate::log_sync::database_relay_url_by_id(host, &database.id)?;
    let owned = database_is_owned(host, &database.id);
    let client = match client_for_base(host, cached, &base) {
        Ok(client) => client,
        Err(err) => {
            tracing::warn!(target: "lastdbd::log_sync", id = %database.id, %err, "sync turn failed");
            if host.relay_base_url().as_deref() == Some(base.as_str()) {
                host.cloud_sync.record_error(err.clone());
            }
            host.cloud_sync.record_turn(&database.id, Some(err), owned);
            retries.back_off_transient(&database.id);
            return None;
        }
    };
    let host = Arc::clone(host);
    let fast_proof = retry::fast_proof_relay(&base);
    Some(Box::pin(async move {
        let seen = Seen::before(&host, database);
        let turn = Box::pin(run_turn(&host, &client, &seen.database)).await;
        Ended {
            seen,
            client,
            fast_proof,
            owned,
            turn,
        }
    }))
}

async fn run_turn(
    host: &Arc<Host>,
    client: &RelayClient,
    database: &Database,
) -> Result<TurnOutcome, String> {
    if crate::log_sync::direct_r2::public::drives(host, &database.id) {
        return crate::log_sync::direct_r2::public::step(host, &database.id).await;
    }
    personal::turn(host, client, database).await
}

/// Record a turn that ended and plan the next one. True when it was clean and left no work.
fn finish(host: &Host, retries: &mut Retries, ended: Ended) -> bool {
    let Ended {
        seen: one,
        client,
        fast_proof,
        owned,
        turn,
    } = ended;
    let id = one.database.id.as_str();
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
            !outcome.more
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
                if personal::waits_for_first_snapshot(&err) {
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
                .record_turn(id, Some(personal::normalize_error(&err)), owned);
            false
        }
    }
}
