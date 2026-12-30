//! In-process catch-up flag. Compiled behavior differs by the `embedded` feature.
//!
//! The shipping daemon asks `soft_restart` to re-exec. An embedded node sets
//! this flag and stays in the same process. `log_sync` and the host call this
//! module; it sits under both of them.

#[cfg(feature = "embedded")]
use std::collections::HashSet;
#[cfg(feature = "embedded")]
use std::path::{Path, PathBuf};
#[cfg(feature = "embedded")]
use std::sync::{Mutex, OnceLock, PoisonError};

#[cfg(feature = "embedded")]
fn requested_homes() -> &'static Mutex<HashSet<PathBuf>> {
    static HOMES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    HOMES.get_or_init(|| Mutex::new(HashSet::new()))
}

#[cfg(feature = "embedded")]
fn home_key(home: &Path) -> PathBuf {
    std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf())
}

/// Ask the embedded node at `home` to close its store, open it again, and replay.
#[cfg(feature = "embedded")]
pub(crate) fn request(home: &Path) {
    requested_homes()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(home_key(home));
}

/// Whether [`request`] has run for `home` since the last [`clear`].
#[cfg(feature = "embedded")]
pub(crate) fn requested(home: &Path) -> bool {
    requested_homes()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&home_key(home))
}

/// The in-process catch-up for `home` finished.
#[cfg(feature = "embedded")]
pub(crate) fn clear(home: &Path) {
    requested_homes()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&home_key(home));
}

/// After enrollment connects an uncaptured store.
///
/// The daemon returns whatever `soft_restart::request` returns, which asks to
/// re-exec. The embedded node records an in-process catch-up and returns
/// false, so the sync loop does not treat the turn as a restart.
pub(crate) fn restart_after_enrollment(home: &std::path::Path) -> bool {
    #[cfg(feature = "embedded")]
    {
        request(home);
        false
    }
    #[cfg(not(feature = "embedded"))]
    {
        let _ = home;
        crate::soft_restart::request()
    }
}

/// Ask for every store of the running node at `home` to close and open again, with the startup
/// steps in between. An embedded node does it when its present turn ends, the daemon with a soft
/// restart. `false` when the daemon cannot restart now.
pub(crate) fn reopen(home: &std::path::Path) -> bool {
    #[cfg(feature = "embedded")]
    {
        request(home);
        true
    }
    #[cfg(not(feature = "embedded"))]
    {
        let _ = home;
        crate::soft_restart::request()
    }
}
