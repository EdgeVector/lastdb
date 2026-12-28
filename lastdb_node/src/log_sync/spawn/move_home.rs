//! Move a relay home to Direct Sync while it serves.
//!
//! An environment with a read origin offers Direct Sync. The home finishes one last relay
//! turn of every database, writes the transport marker, and restarts in place. The next start
//! runs Direct Sync, whose first upload publishes the local database. Until the marker is
//! written the home is a relay home; after it, it is a Direct Sync home. Nothing on the relay
//! and no local record or sync state is removed.

use std::fs::TryLockError;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use disk_format::layout;

use super::client_for_base;
use super::round::Clients;
use crate::host::Host;
use crate::log_sync::{direct_r2, move_steps};

/// How long a move that could not finish waits before it tries again.
const EVERY: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Mover {
    tried: Option<Instant>,
}

impl Mover {
    /// True once the marker is written: the loop runs no more relay turns.
    pub(super) async fn step(&mut self, host: &Arc<Host>, cached: &mut Clients) -> bool {
        if host.moved_to_direct() {
            // Refused while an updater holds writes for a stop: the loop asks again.
            crate::soft_restart::request();
            return true;
        }
        if self.tried.is_some_and(|at| at.elapsed() < EVERY) {
            return false;
        }
        self.tried = Some(Instant::now());
        if !direct_r2::move_offered(host) {
            host.cloud_sync.set_move_waiting(None);
            return false;
        }
        match attempt(host, cached).await {
            Ok(()) => {
                tracing::info!(target: "lastdbd::log_sync", "this home moves to Direct Sync; the node restarts in place");
                crate::soft_restart::request();
                true
            }
            Err(why) => {
                tracing::warn!(target: "lastdbd::log_sync", %why, "the move to Direct Sync waits; the relay sync goes on");
                host.cloud_sync
                    .set_move_waiting(Some(format!("the move to Direct Sync waits: {why}")));
                false
            }
        }
    }
}

async fn attempt(host: &Arc<Host>, cached: &mut Clients) -> Result<(), String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Err("cloud sync is off".into());
    }
    if upgrade_running(&host.home) {
        return Err("an upgrade is still checking this version".into());
    }
    move_steps::ready(host).await?;
    for database in host.databases.all() {
        let client_of = |base: &str| client_for_base(host, cached, base);
        move_steps::finish(host, &database, client_of)
            .await
            .map_err(|unfinished| unfinished.why)?;
    }
    move_steps::commit(host)
}

/// True while `lastdb upgrade` holds its lock. Until it accepts this version it can go back to
/// the one before, which may not open a home that moved.
fn upgrade_running(home: &Path) -> bool {
    let lock = home
        .join(layout::UPGRADE_DIR)
        .join(layout::UPGRADE_LOCK_FILE);
    std::fs::File::open(lock)
        .is_ok_and(|file| matches!(file.try_lock_shared(), Err(TryLockError::WouldBlock)))
}
