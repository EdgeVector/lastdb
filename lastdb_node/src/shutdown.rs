//! The time a clean stop of the daemon may take, and the one line it prints for each stage.
//!
//! launchd lets a user agent exit for 60 seconds at most after SIGTERM (`ExitTimeOut` above 60
//! is lowered to 60, and launchd then sends SIGKILL). A stop that is killed leaves no flush
//! receipt, so the whole of `finish_shutdown` has ONE budget that ends well inside that window.
//! The updater reads [`NEEDED_STOP_SECS`] and refuses a job whose window is shorter.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::signal::unix::{signal, SignalKind};
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::host::Host;

/// The total time from the stop signal to the end of the shutdown stages.
pub const BUDGET: Duration = Duration::from_secs(45);
/// What a service manager must grant a stop: [`BUDGET`] plus the time the process needs to exit.
pub const NEEDED_STOP_SECS: u64 = 50;
/// The part of the budget that only the close of the databases may use.
const CLOSE_RESERVE: Duration = Duration::from_secs(10);

static STOP_REQUESTED: OnceLock<Instant> = OnceLock::new();

/// Record the moment the stop signal arrived. Only the first call counts.
pub fn mark_stop_requested() {
    let _ = STOP_REQUESTED.set(Instant::now());
}

/// Whether the daemon received an external stop signal.
pub fn stop_requested() -> bool {
    STOP_REQUESTED.get().is_some()
}

/// One line per stage to stdout (`lastdbd.out.log`): the stage name and milliseconds, no data.
fn line(name: &str, elapsed: Duration) {
    println!("lastdbd: shutdown stage {name}: {} ms", elapsed.as_millis());
}

/// Print `name` with the milliseconds since the stop signal.
pub fn stage_since_stop(name: &str) {
    if let Some(at) = STOP_REQUESTED.get() {
        line(name, at.elapsed());
    }
}

/// Run `work` and print its stage line.
pub fn stage<T>(name: &str, work: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let out = work();
    line(name, started.elapsed());
    out
}

/// The end of the one budget of a shutdown. It starts at the stop signal when there was one.
pub struct Clock {
    end: Instant,
}

impl Clock {
    pub fn begin() -> Self {
        let start = STOP_REQUESTED.get().copied().unwrap_or_else(Instant::now);
        Self {
            end: start + BUDGET,
        }
    }

    /// What is left for a stage that must leave the close of the databases its reserve.
    pub fn before_close(&self) -> Duration {
        self.end
            .saturating_duration_since(Instant::now())
            .saturating_sub(CLOSE_RESERVE)
    }

    /// What is left of the whole budget.
    pub fn remaining(&self) -> Duration {
        self.end.saturating_duration_since(Instant::now())
    }
}

/// Take SIGTERM and SIGINT: the first one marks the stop and sets `stop`.
///
/// The daemon calls this before a store opens. A start can take as long as a catch-up takes,
/// and a restart in place is such a start in the process the owner already watches. A stop
/// signal that arrives in it must end the node with closed stores and a receipt
/// ([`before_serving`]), and not kill it between two steps of the catch-up.
pub fn take_stop_signals(
    rt: &tokio::runtime::Runtime,
    stop: &Arc<AtomicBool>,
) -> Result<JoinHandle<()>, String> {
    let _guard = rt.enter();
    let mut term = signal(SignalKind::terminate())
        .map_err(|e| format!("failed to register signal handler: {e}"))?;
    let mut intr = signal(SignalKind::interrupt())
        .map_err(|e| format!("failed to register signal handler: {e}"))?;
    let stop = Arc::clone(stop);
    Ok(tokio::spawn(
        async move {
            tokio::select! {
                _ = term.recv() => {}
                _ = intr.recv() => {}
            }
            mark_stop_requested();
            stop.store(true, Ordering::Release);
        }
        .in_current_span(),
    ))
}

/// End a start that received the stop signal before it served anything: no socket is bound and
/// no task runs, so the stores close and the receipt says so. The next start goes on with
/// what this one left (`log_sync::personal::catch_up`).
pub fn before_serving(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    host: &Host,
) -> Result<(), String> {
    stage("databases closed", || {
        rt.block_on(host.shutdown_databases())
    })
    .map_err(|error| format!("a store did not close: {error}"))?;
    stage("receipt written", || {
        crate::host::write_shutdown_flush_receipt(home, std::process::id(), host.process_start_ts)
            .map_err(|e| format!("could not write shutdown flush proof: {e}"))
    })?;
    println!("lastdbd: shutdown signal received before the node served, exiting");
    Ok(())
}
