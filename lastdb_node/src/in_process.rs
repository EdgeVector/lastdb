//! In-process catch-up flag. Compiled behavior differs by the `embedded` feature.
//!
//! The shipping daemon asks `soft_restart` to re-exec. An embedded node sets
//! this flag and stays in the same process. `log_sync` and the host call this
//! module; it sits under both of them.

#[cfg(feature = "embedded")]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "embedded")]
static REQUESTED: AtomicBool = AtomicBool::new(false);

/// Ask the embedded node to close its store, open it again, and replay.
#[cfg(feature = "embedded")]
pub(crate) fn request() {
    REQUESTED.store(true, Ordering::Release);
}

/// Whether [`request`] has run since the last [`clear`].
#[cfg(feature = "embedded")]
pub(crate) fn requested() -> bool {
    REQUESTED.load(Ordering::Acquire)
}

/// The in-process catch-up finished.
#[cfg(feature = "embedded")]
pub(crate) fn clear() {
    REQUESTED.store(false, Ordering::Release);
}

/// After enrollment connects an uncaptured store.
///
/// The daemon returns whatever `soft_restart::request` returns, which asks to
/// re-exec. The embedded node records an in-process catch-up and returns
/// false, so the sync loop does not treat the turn as a restart.
pub(crate) fn restart_after_enrollment() -> bool {
    #[cfg(feature = "embedded")]
    {
        request();
        false
    }
    #[cfg(not(feature = "embedded"))]
    crate::soft_restart::request()
}
