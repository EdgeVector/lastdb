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
use super::refused::{refuse_turn, RefusedTurn};
use super::status::{position, refusal, DISCONNECTED, HOLD};
use crate::host::cloud_sync::BlockedUploadStatus;
use crate::host::Host;
use crate::log_sync::direct_r2::AdmissionError;
use crate::log_sync::personal::writer_fork;
use crate::log_sync::{publish_state, wake, Waited};

/// A turn that ended. `driver` is `None` when the database did not connect.
struct Ended {
    id: String,
    driver: Option<DevDriver>,
    result: Result<DevStep, AdmissionError>,
    /// What to report when another copy of this home took the number of a file.
    conflict: Option<&'static str>,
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
        let woken = wake::consume_wake(&host.home).is_work();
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
        wake::Wake::Databases { work, reset, look } => {
            for id in &work {
                supervisor.wake(id);
                if let Some((head, acked)) = position(host, id) {
                    host.cloud_sync.refresh_upload_queue(id, head, acked);
                }
            }
            for id in &reset {
                supervisor.reset(id);
            }
            for id in &look {
                supervisor.look(id);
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
                conflict: None,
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
    let conflict = match &result {
        Ok(step) if step.clone_conflict => Some(writer_fork::request(host).await),
        _ => None,
    };
    Ended {
        id,
        driver,
        result,
        conflict,
    }
}

/// Open and connect the database when it is not yet, then run one step of it.
async fn advance(
    host: &Host,
    connection: &Connection,
    id: &str,
    driver: &mut Option<DevDriver>,
    woken: bool,
) -> Result<DevStep, AdmissionError> {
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
    driver.step_checked(host, woken).await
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
/// refusal is in the status, as on a relay home, and the turns of the others stand. A database
/// whose uploads the cloud refuses because another copy of the home made them is such a reason.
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
            Ok(_) if ended.conflict.is_some() => {
                failed = failed.or(ended.conflict.map(str::to_owned));
            }
            Err(error) if ended.driver.is_none() => {
                let open = position(host, &ended.id).is_some();
                if failed.is_none() && open && !error.is_payment() {
                    failed = Some(error.message.clone());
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
    let Ended {
        id,
        driver,
        result,
        conflict,
    } = ended;
    // A received database that still waits to open has no position to report.
    let position = position(host, &id);
    match result {
        Ok(_) if conflict.is_some() => {
            let reason = conflict.unwrap_or_default();
            refuse_turn(
                host,
                supervisor,
                RefusedTurn {
                    id: &id,
                    driver,
                    position,
                    diagnostic: reason,
                    reason,
                    wait: HOLD,
                },
            );
        }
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
            let (reason, wait) = refusal(&error, supervisor.prior(&id));
            refuse_turn(
                host,
                supervisor,
                RefusedTurn {
                    id: &id,
                    driver,
                    position,
                    diagnostic: &error.message,
                    reason: &reason,
                    wait,
                },
            );
        }
    }
    if !supervisor.any_refused(host) {
        host.cloud_sync.clear_turn_error();
    }
}
