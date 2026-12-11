//! The stop window of the service job: how long the service manager lets the daemon exit
//! before it ends it by force, and whether that is long enough for a clean stop.

use super::service::{ctl, definition_path, domain, is_mac, plist_buddy, LAUNCHCTL};

/// The time a stop may take beyond the service manager's own stop window.
const STOP_MARGIN_SECS: u64 = 120;

/// The longest `ExitTimeOut` that launchd grants a user agent. It prints "ExitTimeOut is larger
/// than the maximum allowed. Changing it to 60." and `launchctl print` then shows `exit timeout = 60`
/// although the plist file says more (measured 2026-12-02).
pub(super) const LAUNCHD_EXIT_TIMEOUT_MAX: u64 = 60;

/// The `exit timeout` of a loaded job, from the text of `launchctl print`.
fn parse_exit_timeout(text: &str) -> Option<u64> {
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("exit timeout = "))
        .find_map(|rest| rest.trim().parse::<u64>().ok())
}

/// How long the service manager lets the daemon exit after a stop before it would end it
/// by force. On macOS this is what launchd granted the loaded job (`exit timeout` of
/// `launchctl print`), because the plist file can say more than launchd honours; when the job
/// cannot be read it is the `ExitTimeOut` of the file (launchd's default is 20 s), at most
/// [`LAUNCHD_EXIT_TIMEOUT_MAX`]. On Linux it is `TimeoutStopSec` (systemd's default is 90 s).
/// `None` when it never forces (`infinity`).
fn force_window(label: &str) -> Result<Option<u64>, String> {
    let path = definition_path(label)?;
    if is_mac() {
        let target = format!("{}/{label}", domain());
        if let Ok(out) = ctl(LAUNCHCTL, &["print", &target]) {
            if out.ok {
                if let Some(granted) = parse_exit_timeout(&out.stdout_text()) {
                    return Ok(Some(granted));
                }
            }
        }
        let out = plist_buddy(&path, "Print :ExitTimeOut")?;
        let have = if out.ok {
            out.stdout_text().trim().parse::<u64>().unwrap_or(20)
        } else {
            20
        };
        return Ok(Some(have.min(LAUNCHD_EXIT_TIMEOUT_MAX)));
    }
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let value = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("TimeoutStopSec="))
        .map_or("90", str::trim);
    if value == "infinity" {
        return Ok(None);
    }
    Ok(Some(if let Some(min) = value.strip_suffix("min") {
        min.trim().parse::<u64>().map_or(0, |m| m * 60)
    } else {
        value
            .trim_end_matches('s')
            .trim()
            .parse::<u64>()
            .unwrap_or(0)
    }))
}

/// The stop window of the job for `--status`, and the time a clean stop of the node needs.
pub(super) fn stop_window_report(label: &str, stop_timeout_secs: u64) -> StopWindow {
    StopWindow {
        granted_secs: force_window(label).ok().flatten(),
        needed_secs: needed_stop_secs(Some(stop_timeout_secs)),
        source: if is_mac() {
            "launchd exit timeout"
        } else {
            "systemd TimeoutStopSec"
        },
    }
}

/// The stop window of the service job in the `--status` report.
#[derive(serde::Serialize)]
pub(super) struct StopWindow {
    /// Seconds the job manager waits before it kills the node; `None` is no limit.
    pub(super) granted_secs: Option<u64>,
    pub(super) needed_secs: u64,
    pub(super) source: &'static str,
}

/// The seconds a clean stop needs. On macOS the node closes inside its own budget, so this is
/// the same for every config; `stop_timeout_secs` (`None`: not given) only sets it on systemd,
/// where the window can be longer.
fn needed_stop_secs(stop_timeout_secs: Option<u64>) -> u64 {
    if is_mac() {
        lastdb_node::shutdown::NEEDED_STOP_SECS
    } else {
        stop_timeout_secs.unwrap_or(lastdb_node::shutdown::NEEDED_STOP_SECS)
    }
}

/// The bound on one stop: the longer of `stop_timeout_secs` and the service manager's own
/// stop window, plus a margin. After this the old process has exited, or the service
/// manager never stopped it. Derived from the config and the job file, never a constant.
pub(super) fn stop_wait_secs(label: &str, stop_timeout_secs: u64) -> u64 {
    let window = force_window(label)
        .ok()
        .flatten()
        .unwrap_or(stop_timeout_secs);
    window
        .max(stop_timeout_secs)
        .saturating_add(STOP_MARGIN_SECS)
}

/// The service waits at least as long as a clean stop needs before it stops the daemon by
/// force. A shorter wait could end a clean shutdown with SIGKILL, so it is refused. On macOS
/// the need is the node's own shutdown budget plus a margin, and the wait is what launchd
/// granted the loaded job. On Linux the need is `stop_timeout_secs`.
pub(super) fn stop_time_ok(label: &str, stop_timeout_secs: u64) -> Result<(), String> {
    let need = needed_stop_secs(Some(stop_timeout_secs));
    let path = definition_path(label)?;
    let Some(have) = force_window(label)?.filter(|have| *have < need) else {
        return Ok(());
    };
    Err(if is_mac() {
        format!(
            "launchd lets the job {label} exit for only {have} seconds (exit timeout) and then sends SIGKILL; a clean stop of the node needs up to {need} seconds. Set ExitTimeOut to between {need} and {LAUNCHD_EXIT_TIMEOUT_MAX} in {} and reload the job",
            path.display()
        )
    } else {
        format!(
            "the unit {label} lets the daemon stop for only {have}s (TimeoutStopSec); set it to at least {need}s in {} and reload the unit, or set stop_timeout_secs to at most {have} in the home's upgrade/config.toml",
            path.display()
        )
    })
}
