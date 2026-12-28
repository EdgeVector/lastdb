//! Timed home opens: the same owner lock and cleanup as [`RunHome::open`], plus an
//! optional commit-timing observer injected by the caller.

use super::RunHome;
use crate::{CommitTiming, Result};
use std::path::Path;
use std::sync::Arc;

impl RunHome {
    /// Open as [`Self::open`], with an optional commit-timing observer.
    pub fn open_timed(
        root: &Path,
        key: &[u8; 32],
        timing: Option<Arc<dyn CommitTiming>>,
    ) -> Result<Self> {
        Self::open_with(root, key, false, timing)
    }

    /// Open as [`Self::open_logged`], with an optional commit-timing observer.
    pub fn open_logged_timed(
        root: &Path,
        key: &[u8; 32],
        timing: Option<Arc<dyn CommitTiming>>,
    ) -> Result<Self> {
        Self::open_with(root, key, true, timing)
    }

    /// The commit-timing observer this home was opened with, if any.
    #[must_use]
    pub fn commit_timing(&self) -> Option<Arc<dyn CommitTiming>> {
        self.timing.clone()
    }
}
