//! Snapshot and sweep for the embedded proof, and a second device restored
//! from this home's identity. Neither is part of the UniFFI surface.

use std::path::Path;
use std::sync::Arc;

use super::run_on_worker;
use crate::host::cloud_sync::{ReclaimStatus, SnapshotState};
use crate::host::Host;

pub(super) fn restore_peer(
    node: &super::Node,
    destination: &Path,
    relay_url: &str,
) -> Result<(), String> {
    let seed = crate::offline_home::read_home_identity_seed(node.home())?
        .ok_or("the home has no identity key")?;
    std::fs::create_dir_all(destination).map_err(|error| error.to_string())?;
    let key = destination.join(crate::profile::IDENTITY_KEY_FILE);
    crate::profile::private_fs::write_private(&key, seed.as_ref())
        .map_err(|error| format!("the peer identity could not be written: {error}"))?;
    let destination = destination.to_path_buf();
    let relay_url = relay_url.to_owned();
    run_on_worker(node.runtime(), async move {
        crate::log_sync::restore_databases(&destination, &seed, &relay_url, &[])
            .await
            .map(|_| ())
    })
}

pub(super) fn publish_and_sweep(node: &super::Node) -> Result<(), String> {
    node.with_host(|host| {
        crate::log_sync::request_snapshot(host, None).map(|_| ())?;
        let host = Arc::clone(host);
        run_on_worker(node.runtime(), async move {
            // Event-driven: run a sync turn, then wait for the snapshot lane (or
            // reclaim) to signal, instead of burning a fixed yield budget while
            // the lane uploads in the background.
            loop {
                crate::log_sync::sync_once(&host).await;
                if let Some(error) = blocked(&host) {
                    return Err(error);
                }
                if swept(&host) {
                    return Ok(());
                }
                let database_id = host.owned.default_id();
                if crate::log_sync::snapshot_uploading(&host.home, database_id) {
                    crate::log_sync::await_until(&host.home, || {
                        crate::log_sync::snapshot_uploading(&host.home, database_id)
                    })
                    .await;
                    continue;
                }
                // A failed turn leaves the snapshot request pending. Another immediate
                // turn repeats the same failure, so return the recorded error.
                if let Some(error) = turn_error(&host) {
                    return Err(error);
                }
                if work_remains(&host) {
                    continue;
                }
                return Err("the snapshot was not published and the log was not swept".into());
            }
        })
    })
}

fn blocked(host: &Host) -> Option<String> {
    let status = crate::log_sync::known_snapshot(&host.home, host.owned.default_id())?;
    if status.state == SnapshotState::Blocked {
        Some(
            status
                .message
                .unwrap_or_else(|| "the snapshot was refused".into()),
        )
    } else {
        None
    }
}

fn swept(host: &Host) -> bool {
    reclaim(host).is_some_and(|status| status.swept_at_ms.is_some() && status.message.is_none())
}

fn reclaim(host: &Host) -> Option<ReclaimStatus> {
    crate::log_sync::last_reclaim(&host.home, host.owned.default_id())
}

/// True while the default database still has spool, snapshot-request, or reclaim work
/// for another sync turn. False while the snapshot lane is uploading (that wait is the
/// wake path above).
fn work_remains(host: &Host) -> bool {
    let Some(database) = host.databases.get(host.owned.default_id()) else {
        return false;
    };
    crate::log_sync::pending(host, &database)
}

fn turn_error(host: &Host) -> Option<String> {
    host.cloud_sync
        .snapshot(false)
        .databases
        .get(host.owned.default_id())
        .and_then(|row| row.last_turn_error.clone())
}

impl super::Node {
    /// Copy this home's identity into a fresh `destination` and restore its
    /// database from `relay_url`. The restored home is a second device. It is
    /// not opened.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, or the relay holds nothing to restore.
    #[cfg(feature = "embedded")]
    pub fn restore_peer(&self, destination: &Path, relay_url: &str) -> Result<(), String> {
        restore_peer(self, destination, relay_url)
    }

    /// Publish a snapshot of this home and sweep the log entries it covers.
    ///
    /// The call runs sync turns until the sweep has finished. While the snapshot
    /// upload lane runs, it waits for that lane's wake instead of spinning.
    ///
    /// # Errors
    ///
    /// This build is the shipping daemon, the snapshot was refused, or the sweep
    /// did not finish.
    #[cfg(feature = "embedded")]
    pub fn publish_snapshot_and_sweep(&self) -> Result<(), String> {
        publish_and_sweep(self)
    }
}
