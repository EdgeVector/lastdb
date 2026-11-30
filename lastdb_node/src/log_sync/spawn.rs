//! Daemon sync loop: idle without relay URL; otherwise one engine turn for each database.

mod shared_turns;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tracing::Instrument;

use crate::host::Host;

use super::relay::RelayClient;
use super::wake;

const IDLE: Duration = Duration::from_secs(5);
const ACTIVE: Duration = Duration::from_secs(2);

struct TurnReport {
    turn_error: Option<String>,
    personal_ok: bool,
}

pub fn spawn(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    // The status names the snapshot of the personal database this node kept, before the first
    // turn runs.
    {
        let default_id = host.owned.default_id();
        if let Some(snapshot) = super::known_snapshot(&host.home, default_id) {
            host.cloud_sync.record_snapshot(snapshot);
        }
        if let Some(reclaim) = super::last_reclaim(&host.home, default_id) {
            host.cloud_sync.record_reclaim(reclaim);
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

async fn run_turn_and_pause(host: &Arc<Host>, base: &str) {
    let personal_was_pending = super::personal::pending(host);
    let (_, pre_acked) = default_spool(host);
    let _ = wake::consume_wake(&host.home);
    let report = one_turn(host, base).await;
    if let Some(err) = report.turn_error {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %err,
            "sync turn failed"
        );
        host.cloud_sync.record_error(err);
        // Keep the full ACTIVE backoff on errors so 4xx/429 cannot spin when
        // authors keep writing wake markers.
        tokio::time::sleep(ACTIVE).await;
        return;
    }
    // Clear only the turn-wide error slot; per-database upload and download
    // errors remain active until their own upload or pull succeeds.
    host.cloud_sync.clear_turn_error();
    let shareable_ready = shareable_uploads_pending(host);
    let (post_head, post_acked) = default_spool(host);
    let personal_ready = report.personal_ok
        && super::personal::pending(host)
        && (!personal_was_pending
            || post_acked > pre_acked
            // A write can reach the spool after this turn observed its empty page. Its ack has
            // not advanced, but the next turn must drain it before a requested fresh snapshot.
            || post_head > post_acked);
    if shareable_ready || personal_ready {
        wake::wake_loop();
    } else if !report.personal_ok {
        let _ = wake::consume_wake(&host.home);
    }
    wake::pause_unless_wake(&host.home, ACTIVE).await;
}

/// The head and the acknowledged position of the spool of the default database. Both are 0
/// while that database is not open.
fn default_spool(host: &Host) -> (u64, u64) {
    host.default_store().map_or((0, 0), |store| {
        let status = store.db_ops().native_runtime().accepted_status();
        (status.head, status.acked)
    })
}

async fn one_turn(host: &Arc<Host>, base: &str) -> TurnReport {
    let client = match RelayClient::for_host(host, base) {
        Ok(client) => client,
        Err(err) => {
            return TurnReport {
                turn_error: Some(err),
                personal_ok: false,
            };
        }
    };
    // A database that waits for its birth opens when the relay gives it. Its turn runs below.
    super::waiting::open_all_waiting(host).await;
    let owned: Vec<_> = crate::host::owned::registered_databases(&host.home)
        .into_iter()
        .filter(|database| !database.default && syncable_owned(&database.id))
        // A database whose store is not open runs no turn: `/api/status` names it.
        .filter(|database| host.databases.get(&database.id).is_some())
        .collect();
    // Each shared database this node owns runs the engine's turn: read the other owner
    // devices and the members' proposals, decide, renew, send. A failure fails the turn
    // (ACTIVE backoff); the personal database and received shares keep their own status.
    let mut turn_error = None;
    for database in &owned {
        if let Err(err) = Box::pin(super::personal::owned_turn(host, &client, &database.id)).await {
            tracing::warn!(
                target: "lastdbd::log_sync",
                id = %database.id,
                %err,
                "owned shared database turn failed"
            );
            turn_error = Some(err);
        }
    }
    let personal_ok = if host.default_store().is_err() {
        // The default database is not open: it runs no turn, and the others do.
        true
    } else if let Some(err) = super::personal::turn(host, &client).await {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %err,
            "personal database turn failed; shared databases keep the clean path"
        );
        false
    } else {
        true
    };
    // Each received database's replica takes the owner's entries and sends its proposals.
    shared_turns::receive_shares(host, &client).await;
    if let Some(revision) = client.announced_revision() {
        host.cloud_sync.record_relay_revision(revision);
    }
    TurnReport {
        turn_error,
        personal_ok,
    }
}

/// True when any shared database this node owns still has entries in its spool past the
/// relay's acknowledgement, or a snapshot request or a sweep waits. A member's proposal wakes
/// the loop when it is signed.
fn shareable_uploads_pending(host: &Host) -> bool {
    crate::host::owned::registered_databases(&host.home)
        .iter()
        .filter(|database| !database.default)
        .any(|database| {
            let spool = super::store_for(host, &database.id).is_some_and(|store| {
                let status = store.db_ops().native_runtime().accepted_status();
                status.head > status.acked && !status.gap && !status.snapshot_required
            });
            spool || super::personal::owned_requests_pending(host, &database.id)
        })
}

fn syncable_owned(id: &str) -> bool {
    if mutation_log::DatabaseId::from_hex(id).is_err() {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %id,
            "skip sync: database_id is not a 64-hex database id"
        );
        return false;
    }
    true
}
