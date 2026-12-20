//! One cancellable loop for the enrolled personal database. Local writes
//! interrupt idle polling, but only an explicit retry interrupts a refusal.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::{DevDriver, Host};
use crate::host::cloud_sync::is_payment_refusal;
use crate::log_sync::{personal, wake};
use crate::profile::endpoints::Environment;

const HOLD: Duration = Duration::from_secs(600);
const DISCONNECTED: &str = "Direct R2 paused because the DEV connection changed";
const CONFLICT: &str = "Direct R2 writer stream conflict. Staged writes are preserved.";

pub(super) fn connected(host: &Host, relay: &str) -> bool {
    let Ok(Some(saved)) = crate::cloud::load_verified_cloud_credentials(&host.home) else {
        return false;
    };
    saved.env == Environment::Dev
        && saved.api_url == relay
        && saved.connection.is_some()
        && crate::profile::user_hash_from_pubkey(&host.keypair.public_key_base64())
            .is_ok_and(|id| saved.expected_account_id.as_ref() == Some(&id))
}

pub(super) async fn run(host: &Host, stop: &AtomicBool, driver: DevDriver) -> Result<(), String> {
    tokio::select! {
        biased;
        () = stopped(stop) => Ok(()),
        result = work(host, driver) => result,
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

async fn work(host: &Host, mut driver: DevDriver) -> Result<(), String> {
    let id = host.owned.default_id();
    let mut deadline = Instant::now();
    let mut retry = None;
    loop {
        if !crate::cloud::sync_enabled(&host.home) {
            wake::pause_while_off(&host.home).await;
            deadline = Instant::now();
            retry = None;
            continue;
        }
        let (local, reset) = match wake::consume_wake(&host.home) {
            wake::Wake::Explicit => (false, true),
            wake::Wake::Databases { work, reset } => (work.contains(id), reset.contains(id)),
            wake::Wake::None => (false, false),
        };
        let wait = deadline.saturating_duration_since(Instant::now());
        if !wait.is_zero() && !reset && (!local || retry.is_some()) {
            if local {
                let (head, acked) = position(host, id)?;
                host.cloud_sync.refresh_upload_queue(id, head, acked);
            }
            wake::pause_unless_wake(&host.home, wait).await;
            continue;
        }
        let result = if connected(host, driver.relay()) {
            driver.step(host, reset).await
        } else {
            Err(DISCONNECTED.to_owned())
        };
        let (head, acked) = position(host, id)?;
        let wait = match result {
            Ok(step) if step.clone_conflict => {
                report_error(host, id, head, acked, CONFLICT);
                return Err(CONFLICT.into());
            }
            Ok(step) => {
                retry = None;
                host.cloud_sync.clear_turn_error();
                host.cloud_sync
                    .record_upload(id, head, acked, None, None, true);
                let (tip, blocked) = driver.download_status();
                let held =
                    blocked.then(|| "Direct R2 replay is waiting at a verified file".to_owned());
                host.cloud_sync
                    .record_download(id, Some(tip), held.clone(), true);
                host.cloud_sync.record_turn(id, held, true);
                step.wait
            }
            Err(error) => {
                let (reason, wait) = refusal(&error, retry);
                report_error(host, id, head, acked, &reason);
                retry = Some(wait);
                wait
            }
        };
        let wait = host
            .cloud_sync
            .recheck_billing(driver.relay())
            .await
            .map_or(wait, |until| until.min(wait));
        deadline = Instant::now() + wait;
        wake::pause_unless_wake(&host.home, wait).await;
    }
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
    if error.contains("does not yet admit attached files") {
        return ("Direct R2 cannot sync attached files yet".into(), HOLD);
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
