//! The soft restart: the daemon stops cleanly and runs its own program again in place.
//!
//! A database that is behind what the relay kept catches up when the node starts
//! (`log_sync` catch-up, `docs/designs/catch-up-at-startup.md`). A running node that finds a
//! database behind therefore starts again. It does not exit and wait for a service manager:
//! one does not always start an exited job again, and a node started by hand has none. After
//! the clean stop it replaces its own process image with the program it was started from, with
//! the same arguments and environment. The process id does not change, so to the system it is
//! the same running job.
//!
//! The job keeps its identity over the restart: the process id, and the start time that
//! `/api/v2/system/boot-identity` and the shutdown receipt name ([`process_start_ts`]). Whoever
//! watches the job by that pair (`lastdb upgrade`, a harness that started it) sees one job.
//!
//! - [`remember_program`] runs first in `main`: it resolves the program file once, so a later
//!   restart never runs another version that took its name meanwhile.
//! - [`request`] asks for the restart. It is refused while `lastdb upgrade` holds writes for a
//!   stop (`prepare_stop`): that stop is the updater's.
//! - The sync loop stops the node when a restart is asked for ([`requested`]), and `main` calls
//!   [`exec`] after the clean stop.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

/// The program file this process runs, and its arguments.
static PROGRAM: OnceLock<(PathBuf, Vec<OsString>)> = OnceLock::new();
/// A restart was asked for.
static REQUESTED: AtomicBool = AtomicBool::new(false);
/// The start time of this job: of the first start, when the process restarted itself since.
static START: OnceLock<u64> = OnceLock::new();
/// How a restart hands the start time to the program it runs: `<process id>:<start time>`. The
/// process id makes it count only in the process that restarted itself, not in a child of it.
const KEPT_START: &str = "LASTDBD_SOFT_RESTART_START";

/// The start time of this running job, in Unix seconds. `now` is the time of this start; a
/// process that restarted itself in place keeps the time of its first start.
pub fn process_start_ts(now: u64) -> u64 {
    *START.get_or_init(|| kept_start().unwrap_or(now))
}

fn kept_start() -> Option<u64> {
    let kept = std::env::var(KEPT_START).ok()?;
    let (pid, start) = kept.split_once(':')?;
    if pid.parse::<u32>().ok()? != std::process::id() {
        return None;
    }
    start.parse().ok()
}

/// Resolve and keep the program file and the arguments of this process. Call it once, before
/// anything else. A process that cannot name its program never restarts itself.
pub fn remember_program() {
    let Ok(program) = std::env::current_exe().and_then(std::fs::canonicalize) else {
        return;
    };
    let _ = PROGRAM.set((program, std::env::args_os().skip(1).collect()));
}

/// Ask for a soft restart. `false` when it cannot happen now: the program is not known, or an
/// updater holds writes for a stop. The caller asks again later.
pub fn request() -> bool {
    if PROGRAM.get().is_none() || crate::prepare_stop::holding() {
        return false;
    }
    REQUESTED.store(true, Ordering::Release);
    true
}

/// True once a soft restart was asked for.
pub fn requested() -> bool {
    REQUESTED.load(Ordering::Acquire)
}

/// Replace this process with its own program. It returns only when that failed, with the cause.
pub fn exec() -> String {
    use std::os::unix::process::CommandExt as _;
    let Some((program, arguments)) = PROGRAM.get() else {
        return "the program of this process is not known".to_owned();
    };
    let mut command = std::process::Command::new(program);
    command.args(arguments);
    if let Some(start) = START.get() {
        command.env(KEPT_START, format!("{}:{start}", std::process::id()));
    }
    let error = command.exec();
    format!("the program could not be run again: {error}")
}
