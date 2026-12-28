//! An embedded node moves its own relay home to Direct Sync, in its sync turn.
//!
//! The home keeps its key, and with it its account, and everything it holds. The app has
//! nothing to do.

use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use super::{run_on_worker, Node};
use crate::host::Host;
use crate::log_sync::move_steps;

/// How long a move that could not finish waits before it tries again.
const EVERY: Duration = Duration::from_secs(60);

impl Node {
    /// Called after a relay turn. The home moves once one last turn of every open database
    /// has brought in what others wrote and sent what this node wrote, or the relay refused
    /// it for good. A failure that can pass is tried again after [`EVERY`].
    ///
    /// Once the marker is written, this reopens the home in process, as a catch-up does,
    /// and the next turn is a Direct Sync turn.
    ///
    /// # Errors
    ///
    /// The node is closed, or the moved home could not be opened again.
    pub(super) fn move_to_direct(&self) -> Result<(), String> {
        {
            let host = self.with_host(|host| Ok(Arc::clone(host)))?;
            if !host.moved_to_direct() && !self.mark_direct(host) {
                return Ok(());
            }
        }
        // No handle on the host is held here: the reopen waits for the store to close.
        super::catch_up::run(self)
    }

    /// Write the marker of Direct Sync when this home can move now.
    fn mark_direct(&self, host: Arc<Host>) -> bool {
        // A home that another relay serves stays on it: it could not open as a Direct Sync home.
        let foreign = self
            .relay_url()
            .is_some_and(|url| !crate::profile::endpoints::is_own_cloud_api(url));
        if foreign
            || crate::log_sync::direct_r2::require_environment().is_err()
            || crate::log_sync::direct_r2::auto::unenrolled(&host.home)
            || !crate::cloud::sync_enabled(&host.home)
            || !self.move_due()
        {
            return false;
        }
        let done = run_on_worker(&self.rt, async move {
            let done = async {
                move_steps::ready(&host).await?;
                move_steps::last_relay_turns(&host).await?;
                move_steps::commit(&host)
            }
            .await;
            let waiting = done.as_ref().err();
            host.cloud_sync.set_move_waiting(
                waiting.map(|why| format!("the move to Direct Sync waits: {why}")),
            );
            done
        });
        match done {
            Ok(()) => {
                tracing::info!(target: "lastdb_node::embedded", "this home moves to Direct Sync; the node reopens it");
                true
            }
            Err(why) => {
                tracing::warn!(target: "lastdb_node::embedded", %why, "the move to Direct Sync waits; the relay sync goes on");
                false
            }
        }
    }

    /// Whether the last try is old enough, and note this one.
    fn move_due(&self) -> bool {
        let handle = self.direct_handle();
        let mut state = handle.lock().unwrap_or_else(PoisonError::into_inner);
        if state.move_tried.is_some_and(|at| at.elapsed() < EVERY) {
            return false;
        }
        state.move_tried = Some(Instant::now());
        true
    }
}
