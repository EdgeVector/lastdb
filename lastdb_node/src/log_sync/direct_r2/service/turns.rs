//! One cancellable loop for every enrolled owned database. Local writes
//! interrupt idle polling, but only an explicit retry interrupts a refusal.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::super::metrics::trace;
use super::super::supervisor::DevSupervisor;
use crate::host::cloud_sync::is_payment_refusal;
use crate::host::Host;
use crate::log_sync::{personal, wake, Waited};
use crate::profile::endpoints::Environment;

const HOLD: Duration = Duration::from_secs(600);
const DISCONNECTED: &str = "Direct R2 paused because the DEV connection changed";
const CONFLICT: &str = "Direct R2 writer stream conflict. Staged writes are preserved.";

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
    saved.env == Environment::Dev
        && saved.api_url == relay
        && saved.connection.is_some()
        && crate::profile::user_hash_from_pubkey(&host.keypair.public_key_base64())
            .is_ok_and(|id| saved.expected_account_id.as_ref() == Some(&id))
}

pub(in crate::log_sync::direct_r2) async fn run(
    host: &Host,
    stop: &AtomicBool,
    supervisor: DevSupervisor,
) -> Result<(), String> {
    tokio::select! {
        biased;
        () = stopped(stop) => Ok(()),
        result = work(host, supervisor) => {
            if let Err(error) = &result {
                trace::failure("stopped", error);
            }
            result
        }
    }
}

pub(in crate::log_sync::direct_r2) async fn pending(
    host: &Host,
    stop: &AtomicBool,
) -> Result<(), String> {
    let waiting = async {
        let mut next_public = Instant::now();
        let mut next_connect = Instant::now();
        let mut backoff = Duration::from_secs(1);
        loop {
            let wake = crate::log_sync::wake::consume_wake(&host.home);
            let woken = !matches!(wake, crate::log_sync::wake::Wake::None);
            if !super::super::auto::unenrolled(&host.home)
                && crate::cloud::sync_enabled(&host.home)
                && (woken || Instant::now() >= next_connect)
            {
                let startup = Box::pin(super::super::startup::start_node(host));
                match tokio::time::timeout(Duration::from_secs(600), startup).await {
                    Ok(Ok(supervisor)) => return supervisor,
                    Ok(Err(error)) => {
                        trace::failure("enroll", &error);
                        tracing::debug!(target: "lastdbd::log_sync", %error, "direct R2 enrollment is waiting");
                        host.cloud_sync.record_error(
                            "Direct R2 enrollment is waiting. Local writes stay queued.",
                        );
                    }
                    Err(_) => host
                        .cloud_sync
                        .record_error("Direct R2 enrollment timed out. Local writes stay queued."),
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
            crate::log_sync::wake::pause_unless_wake(&host.home, Duration::from_millis(250)).await;
        }
    };
    let supervisor = tokio::select! {
        biased;
        () = stopped(stop) => return Ok(()),
        supervisor = waiting => supervisor,
    };
    run(host, stop, supervisor).await
}

async fn stopped(stop: &AtomicBool) {
    while !stop.load(Ordering::Acquire) && !crate::soft_restart::requested() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if crate::soft_restart::requested() {
        stop.store(true, Ordering::Release);
    }
}

async fn work(host: &Host, mut supervisor: DevSupervisor) -> Result<(), String> {
    let mut deadline = Instant::now();
    let mut retry = None;
    loop {
        if !crate::cloud::sync_enabled(&host.home) {
            wake::pause_while_off(&host.home).await;
            deadline = Instant::now();
            retry = None;
            continue;
        }
        let (local, reset, all) = match wake::consume_wake(&host.home) {
            wake::Wake::Explicit => (HashSet::new(), HashSet::new(), true),
            wake::Wake::Databases { work, reset } => (work, reset, false),
            wake::Wake::None => (HashSet::new(), HashSet::new(), false),
        };
        let ids = supervisor.ids();
        let any_local = all || ids.iter().any(|id| local.contains(id));
        let any_reset = all || !reset.is_empty();
        let wait = deadline.saturating_duration_since(Instant::now());
        if !wait.is_zero() && !any_reset && (!any_local || retry.is_some()) {
            for id in &ids {
                if local.contains(id) {
                    let (head, acked) = position(host, id)?;
                    host.cloud_sync.refresh_upload_queue(id, head, acked);
                }
            }
            wake::pause_unless_wake(&host.home, wait).await;
            continue;
        }
        let wait = if connected(host, supervisor.relay()) {
            retry = None;
            if all {
                supervisor.release_all();
            }
            for id in &reset {
                supervisor.release(id);
            }
            open_databases(host, &mut supervisor).await;
            run_round(host, &mut supervisor, &local, &reset, all).await?
        } else {
            let id = supervisor.ids().into_iter().next().unwrap_or_default();
            let (head, acked) = if id.is_empty() {
                (0, 0)
            } else {
                position(host, &id)?
            };
            report_error(host, &id, head, acked, DISCONNECTED);
            retry = Some(HOLD);
            HOLD
        };
        let recheck = host.cloud_sync.recheck_billing(supervisor.relay()).await;
        if let Some(until) = recheck {
            supervisor.recheck_within(until);
        }
        let wait = recheck.map_or(wait, |until| until.min(wait));
        deadline = Instant::now() + wait;
        wake::pause_unless_wake(&host.home, wait).await;
    }
}

/// Open each received database that still waits, and a driver for each database without one.
/// One that cannot open yet waits like a failed turn. It must not end the task: the daemon
/// stops when the task does.
async fn open_databases(host: &Host, supervisor: &mut DevSupervisor) {
    for waiting in host.databases.waiting() {
        let id = &waiting.id;
        if supervisor.is_held(id) || !super::super::public::is_given_direct_r2(host, id) {
            continue;
        }
        match crate::log_sync::open_waiting(host, id).await {
            Waited::Open => supervisor.release(id),
            Waited::Waits | Waited::NeedsUpgrade => {
                let still = host.databases.waiting();
                let cause = still
                    .iter()
                    .find(|row| row.id == *id)
                    .map_or("", |row| row.error.as_str());
                trace::failure("share", cause);
                let (_, wait) = refusal(cause, supervisor.prior(id));
                supervisor.hold(id, wait);
            }
            Waited::Failed(error) => trace::failure("share", &error),
        }
    }
    for (id, error) in supervisor.sync_owned(host).await {
        trace::failure("enroll", &error);
        tracing::warn!(target: "lastdbd::log_sync", %error, "a direct R2 database did not enroll; the node tries again");
        let (reason, wait) = refusal(&error, supervisor.prior(&id));
        host.cloud_sync.record_error(reason);
        supervisor.hold(&id, wait);
    }
}

/// Run one turn of every database that is due. A refused database waits alone.
pub(super) async fn run_round(
    host: &Host,
    supervisor: &mut DevSupervisor,
    local: &HashSet<String>,
    reset: &HashSet<String>,
    all: bool,
) -> Result<Duration, String> {
    let mut soonest = Duration::from_secs(10 * 60);
    for id in supervisor.ids() {
        if supervisor.is_held(&id) {
            continue;
        }
        let wake_db = all || local.contains(&id) || reset.contains(&id);
        let result = supervisor.step_one(host, &id, wake_db).await;
        let (head, acked) = position(host, &id)?;
        match result {
            Ok(step) if step.clone_conflict => {
                report_error(host, &id, head, acked, CONFLICT);
                return Err(CONFLICT.into());
            }
            Ok(step) => {
                supervisor.release(&id);
                host.cloud_sync
                    .record_upload(&id, head, acked, None, None, true);
                let (tip, blocked) = supervisor
                    .get_mut(&id)
                    .ok_or("direct R2 database left during turn")?
                    .download_status();
                let held =
                    blocked.then(|| "Direct R2 replay is waiting at a verified file".to_owned());
                host.cloud_sync
                    .record_download(&id, Some(tip), held.clone(), true);
                host.cloud_sync.record_turn(&id, held, true);
                soonest = soonest.min(step.wait);
            }
            Err(error) => {
                trace::failure("turn", &error);
                let (reason, wait) = refusal(&error, supervisor.prior(&id));
                report_error(host, &id, head, acked, &reason);
                supervisor.hold(&id, wait);
            }
        }
    }
    let Some(next) = supervisor.next_retry() else {
        host.cloud_sync.clear_turn_error();
        return Ok(soonest);
    };
    Ok(soonest.min(next))
}

fn position(host: &Host, id: &str) -> Result<(u64, u64), String> {
    let database = host
        .databases
        .get(id)
        .ok_or("direct R2 owner database closed")?;
    let status = database.store.db_ops().native_runtime().accepted_status();
    Ok((status.head, status.acked))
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
    if error == DISCONNECTED {
        return (DISCONNECTED.into(), HOLD);
    }
    if is_payment_refusal(error) || personal::is_retired(error) {
        return (personal::normalize_error(error), HOLD);
    }
    if error.contains("HTTP 40") {
        return (
            "Direct R2 admission refused. Local writes stay queued.".into(),
            HOLD,
        );
    }
    let wait = prior
        .unwrap_or(Duration::from_secs(1))
        .saturating_mul(2)
        .min(Duration::from_secs(60));
    (
        "Direct R2 sync failed. Pending work is preserved.".into(),
        wait,
    )
}
