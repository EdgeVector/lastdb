//! A short pause of local writes, so that the log can catch up with the store before a cut.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::{timeout_at, Instant};

use super::transaction::PendingBatch;
use super::{run_blocking, PackRuntime};
use crate::storage::disk_backup::accepted::is_replaying;
use crate::storage::error::StorageResult;

/// New local writes wait while this is held, until a cut is pinned or its limit has passed.
pub struct WritePause(Arc<PackRuntime>);

impl Drop for WritePause {
    fn drop(&mut self) {
        self.0.resume_writes();
    }
}

impl PackRuntime {
    /// Let new local writes wait, none of them past `limit` from now. Those that began before go
    /// on, and so do entries of other devices and the confirmations of uploads.
    ///
    /// The pending merges run first, while writes still go on: a cut waits for them.
    ///
    /// # Errors
    /// A merge failed. No write waits.
    pub async fn pause_writes(self: &Arc<Self>, limit: Duration) -> StorageResult<WritePause> {
        let runtime = Arc::clone(self);
        run_blocking(move || runtime.settle_runs()).await?;
        self.paused_until.send_replace(Some(Instant::now() + limit));
        Ok(WritePause(Arc::clone(self)))
    }

    pub(in crate::storage) fn resume_writes(&self) {
        self.paused_until.send_replace(None);
    }

    /// Wait for the end of a pause. Call it before a local write takes a lock.
    pub(crate) async fn writes_resumed(&self) {
        // A write inside an open transaction holds what the upload needs.
        if is_replaying(self) || PendingBatch::current(self).is_some() {
            return;
        }
        let mut paused = self.paused_until.subscribe();
        let until = *paused.borrow();
        if let Some(until) = until {
            let _ = timeout_at(until, paused.wait_for(Option::is_none)).await;
        }
    }
}
