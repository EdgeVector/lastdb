//! Every database of the home takes its own turns, side by side. Local writes interrupt idle
//! polling, but only an explicit retry interrupts a refusal.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::FuturesUnordered;
use futures::StreamExt;

use super::super::metrics::trace;
use super::super::share::DirectLink;
use super::super::supervisor::{Connection, DevSupervisor, Start};
use super::super::{DevDriver, DevStep, TURNS_AT_ONCE};
use crate::host::cloud_sync::{is_payment_refusal, BlockedUploadStatus};
use crate::host::Host;
use crate::log_sync::{personal, publish_state, wake, Waited};

const HOLD: Duration = Duration::from_secs(600);
const DISCONNECTED: &str = "Direct Sync paused because the cloud connection changed";
const CONFLICT: &str = "Direct Sync writer stream conflict. Staged writes are preserved.";

/// A turn that ended. `driver` is `None` when the database did not connect.
struct Ended {
    id: String,
    driver: Option<DevDriver>,
    result: Result<DevStep, String>,
}

type Running<'a> = FuturesUnordered<Pin<Box<dyn Future<Output = Ended> + Send + 'a>>>;
/// Snapshots on their way up. Each yields its database when it is done.
type Uploads<'a> = FuturesUnordered<Pin<Box<dyn Future<Output = String> + Send + 'a>>>;
type Billing<'a> = Pin<Box<dyn Future<Output = Option<Duration>> + Send + 'a>>;

pub(super) fn connected(host: &Host, relay: &str) -> bool {
    #[cfg(feature = "embedded")]
    if super::super::auto::absent(&host.home.join(crate::host::IDENTITY_KEY_FILE)) {
        let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
        return super::super::startup::validate_connection(&host.home, &seed)
            .is_ok_and(|saved| saved == relay);
    }
    let Ok(Some(saved)) = crate::cloud::load_verified_cloud_credentials(&host.home) else {
        return false;
    };
    super::super::require_environment() == Ok(saved.env)
        && saved.api_url == relay
        && saved.connection.is_some()
        && crate::profile::user_hash_from_pubkey(&host.keypair.public_key_base64())
            .is_ok_and(|id| saved.expected_account_id.as_ref() == Some(&id))
}

/// Serve public shares until the home is connected, then every database. Ends only on a stop.
pub(super) async fn run(host: &Host, stop: &AtomicBool) {
    tokio::select! {
        biased;
        () = stopped(stop) => {}
        () = async {
            let supervisor = connect(host).await;
            work(host, supervisor).await;
        } => {}
    }
}

async fn connect(host: &Host) -> DevSupervisor {
    let mut next_public = Instant::now();
    let mut next_connect = Instant::now();
    let mut backoff = Duration::from_secs(1);
    loop {
        let woken = !matches!(wake::consume_wake(&host.home), wake::Wake::None);
        if !super::super::auto::unenrolled(&host.home)
            && crate::cloud::sync_enabled(&host.home)
            && (woken || Instant::now() >= next_connect)
        {
            // The databases of a home without an account capture nothing. They do after a restart.
            let uncaptured = host.has_open_uncaptured_owned();
            if host
                .cloud_sync
                .wake_or_restart_if_uncaptured(host, uncaptured)
            {
                return std::future::pending().await;
            }
            match super::super::startup::start_node(host) {
                Ok(supervisor) => return supervisor,
                Err(error) => {
                    trace::failure("enroll", &error);
                    tracing::debug!(target: "lastdbd::log_sync", %error, "direct R2 enrollment is waiting");
                    host.cloud_sync.record_error(
                        "Direct Sync enrollment is waiting. Local writes stay queued.",
                    );
                }
            }
            next_connect = Instant::now() + backoff;
            backoff = backoff.saturating_mul(2).min(Duration::from_secs(60));
        }
        if woken || Instant::now() >= next_public {
            super::super::auto::public_turn(host).await;
            let joining = host
                .owned
                .rows()
                .iter()
                .any(|row| host.databases.waiting_entry(&row.id).is_some());
            next_public = Instant::now() + Duration::from_secs(if joining { 1 } else { 10 });
        }
        // Enrollment is written by another process; check for its credentials promptly.
        wake::pause_unless_wake(&host.home, Duration::from_millis(250)).await;
    }
}

async fn stopped(stop: &AtomicBool) {
    while !stop.load(Ordering::Acquire) && !crate::soft_restart::requested() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if crate::soft_restart::requested() {
        stop.store(true, Ordering::Release);
    }
}

/// Run the turns of every database side by side. A slow, refused or conflicting database
/// changes only its own next turn.
async fn work(host: &Host, mut supervisor: DevSupervisor) {
    let mut running = Running::new();
    let mut uploads = Uploads::new();
    let mut billing: Option<Billing<'_>> = None;
    loop {
        let on = crate::cloud::sync_enabled(&host.home);
        if on {
            supervisor.refresh(host);
            take_wakes(host, &mut supervisor);
            start_due(host, &mut supervisor, &mut running, &BTreeSet::new());
        } else if running.is_empty() {
            wake::pause_while_off(&host.home).await;
            supervisor.reset_all();
            continue;
        }
        let wait = if on && running.len() < TURNS_AT_ONCE {
            supervisor.pause()
        } else {
            HOLD
        };
        tokio::select! {
            Some(id) = uploads.next(), if !uploads.is_empty() => supervisor.wake(&id),
            Some(mut ended) = running.next(), if !running.is_empty() => {
                start_upload(host, &supervisor, &mut ended, &uploads);
                finish(host, &mut supervisor, ended);
                if billing.is_none() {
                    let relay = supervisor.relay().to_owned();
                    billing = Some(Box::pin(async move {
                        host.cloud_sync.recheck_billing(&relay).await
                    }));
                }
            }
            recheck = settle(&mut billing), if billing.is_some() => {
                billing = None;
                if let Some(within) = recheck {
                    supervisor.recheck_within(within);
                }
            }
            () = wake::pause_unless_wake(&host.home, wait), if on => {}
        }
    }
}

async fn settle(billing: &mut Option<Billing<'_>>) -> Option<Duration> {
    billing.as_mut()?.await
}

fn take_wakes(host: &Host, supervisor: &mut DevSupervisor) {
    match wake::consume_wake(&host.home) {
        wake::Wake::Explicit => supervisor.reset_all(),
        wake::Wake::Databases { work, reset } => {
            for id in &work {
                supervisor.wake(id);
                if let Some((head, acked)) = position(host, id) {
                    host.cloud_sync.refresh_upload_queue(id, head, acked);
                }
            }
            for id in &reset {
                supervisor.reset(id);
            }
        }
        wake::Wake::None => {}
    }
}

/// Start due turns up to the limit. While the home is disconnected each due database is
/// refused instead, and keeps its driver.
fn start_due<'a>(
    host: &'a Host,
    supervisor: &mut DevSupervisor,
    running: &mut Running<'a>,
    skip: &BTreeSet<String>,
) {
    let mut online = None;
    while running.len() < TURNS_AT_ONCE {
        let Some(start) = supervisor.start(skip) else {
            return;
        };
        if *online.get_or_insert_with(|| connected(host, supervisor.relay())) {
            running.push(Box::pin(turn(host, supervisor.connection(), start)));
        } else {
            let ended = Ended {
                id: start.id,
                driver: start.driver,
                result: Err(DISCONNECTED.into()),
            };
            finish(host, supervisor, ended);
        }
    }
}

/// Publish the snapshot that a turn cut. It takes no place among the turns.
fn start_upload<'a>(
    host: &'a Host,
    supervisor: &DevSupervisor,
    ended: &mut Ended,
    uploads: &Uploads<'a>,
) {
    let Some(renewal) = ended.driver.as_mut().and_then(DevDriver::take_renewal) else {
        return;
    };
    let (connection, id) = (supervisor.connection(), ended.id.clone());
    uploads.push(Box::pin(async move {
        connection.publish(host, renewal).await;
        id
    }));
}

async fn turn(host: &Host, connection: Arc<Connection>, start: Start) -> Ended {
    let Start {
        id,
        mut driver,
        woken,
    } = start;
    let result = advance(host, &connection, &id, &mut driver, woken).await;
    Ended { id, driver, result }
}

/// Open and connect the database when it is not yet, then run one step of it.
async fn advance(
    host: &Host,
    connection: &Connection,
    id: &str,
    driver: &mut Option<DevDriver>,
    woken: bool,
) -> Result<DevStep, String> {
    if driver.is_none() {
        if host.databases.waiting_entry(id).is_some() {
            open_received(host, id)
                .await
                .inspect_err(|error| trace::failure("share", error))?;
        }
        let opened = connection.open(host, id).await;
        *driver = Some(opened.inspect_err(|error| trace::failure("enroll", error))?);
    }
    let driver = driver.as_mut().ok_or("direct R2 driver missing")?;
    let step = driver.step(host, woken).await?;
    if step.clone_conflict {
        return Err(CONFLICT.into());
    }
    Ok(step)
}

async fn open_received(host: &Host, id: &str) -> Result<(), String> {
    DirectLink::from_registry(host, id)?;
    match crate::log_sync::open_waiting(host, id).await {
        Waited::Open => Ok(()),
        Waited::Waits | Waited::NeedsUpgrade => {
            let waiting = host.databases.waiting().into_iter();
            Err(waiting
                .filter(|row| row.id == id)
                .map(|row| row.error)
                .next()
                .unwrap_or_default())
        }
        Waited::Failed(error) => Err(error),
    }
}

/// Exactly one turn of every database. Returns those that connected, or the first reason that
/// an open database could not. A database the account may not store is not such a reason: its
/// refusal is in the status, as on a relay home, and the turns of the others stand.
#[cfg(feature = "embedded")]
pub(super) async fn one_round(
    host: &Host,
    supervisor: &mut DevSupervisor,
) -> Result<Vec<String>, String> {
    supervisor.refresh(host);
    supervisor.reset_all();
    let mut running = Running::new();
    let mut done = BTreeSet::new();
    let mut ran = Vec::new();
    let mut failed = None;
    let mut uploads = Uploads::new();
    loop {
        start_due(host, supervisor, &mut running, &done);
        let Some(mut ended) = running.next().await else {
            break;
        };
        start_upload(host, supervisor, &mut ended, &uploads);
        done.insert(ended.id.clone());
        match &ended.result {
            Err(error) if ended.driver.is_none() => {
                let open = position(host, &ended.id).is_some();
                if failed.is_none() && open && !is_payment_refusal(error) {
                    failed = Some(error.clone());
                }
            }
            _ => ran.push(ended.id.clone()),
        }
        finish(host, supervisor, ended);
    }
    while uploads.next().await.is_some() {}
    failed.map_or(Ok(ran), Err)
}

/// Report a turn that ended and plan the next one of its database.
fn finish(host: &Host, supervisor: &mut DevSupervisor, ended: Ended) {
    let Ended { id, driver, result } = ended;
    // A received database that still waits to open has no position to report.
    let position = position(host, &id);
    match result {
        Ok(step) => {
            if let (Some((head, acked)), Some(driver)) = (position, &driver) {
                let status = &host.cloud_sync;
                let refused = publish_state::grant_refusal(&id);
                let oldest = refused.clone().map(|reason| BlockedUploadStatus {
                    seq: acked.saturating_add(1),
                    time_ms: None,
                    reason,
                });
                status.record_upload(&id, head, acked, refused, oldest, true);
                let (tip, blocked) = driver.download_status();
                let held =
                    blocked.then(|| "Direct Sync replay is waiting at a verified file".to_owned());
                status.record_download(&id, Some(tip), held.clone(), true);
                status.record_turn(&id, held, true);
            }
            supervisor.end(&id, driver, step.wait, false);
        }
        Err(error) => {
            trace::failure("turn", &error);
            tracing::debug!(target: "lastdbd::log_sync", %id, %error, "the direct R2 turn of a database failed; the others run");
            let (reason, wait) = refusal(&error, supervisor.prior(&id));
            if let Some((head, acked)) = position {
                report_error(host, &id, head, acked, &reason);
            }
            supervisor.end(&id, driver, wait, true);
        }
    }
    if !supervisor.any_refused(host) {
        host.cloud_sync.clear_turn_error();
    }
}

/// The local write position, or `None` when the database is not open.
fn position(host: &Host, id: &str) -> Option<(u64, u64)> {
    let database = host.databases.get(id)?;
    let status = database.store.db_ops().native_runtime().accepted_status();
    Some((status.head, status.acked))
}

fn report_error(host: &Host, id: &str, head: u64, acked: u64, reason: &str) {
    host.cloud_sync.record_error(reason);
    let error = (acked < head).then(|| reason.to_owned());
    host.cloud_sync
        .record_upload(id, head, acked, error, None, true);
    host.cloud_sync
        .record_turn(id, Some(reason.to_owned()), true);
}

fn refusal(error: &str, prior: Option<Duration>) -> (String, Duration) {
    if error == DISCONNECTED || error == CONFLICT {
        return (error.to_owned(), HOLD);
    }
    if is_payment_refusal(error) || personal::is_retired(error) {
        return (personal::normalize_error(error), HOLD);
    }
    if error.contains("HTTP 40") {
        return (
            "Direct Sync admission refused. Local writes stay queued.".into(),
            HOLD,
        );
    }
    let wait = prior
        .unwrap_or(Duration::from_secs(1))
        .saturating_mul(2)
        .min(Duration::from_secs(60));
    (
        "Direct Sync failed. Pending work is preserved.".into(),
        wait,
    )
}
