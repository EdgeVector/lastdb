//! The service backends: a launchd LaunchAgent on macOS and a systemd user unit on
//! Linux. The files are contract section 11.

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::config::valid_label;
use super::procs;
pub(super) use super::service_jobfile::{
    backup_definition, restore_definition, rewrite_definition,
};

const PLIST_BUDDY: &str = "/usr/libexec/PlistBuddy";
const TOOL_LIMIT: Duration = Duration::from_secs(60);

pub(super) fn is_mac() -> bool {
    cfg!(target_os = "macos")
}

fn user_home() -> Result<PathBuf, String> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or_else(|| "HOME is required".to_string())
}

pub(super) fn domain() -> String {
    format!("gui/{}", rustix::process::getuid().as_raw())
}

pub(super) fn plist_path(label: &str) -> Result<PathBuf, String> {
    Ok(user_home()?
        .join("Library/LaunchAgents")
        .join(format!("{label}.plist")))
}

/// A systemd unit name always ends in `.service` here.
pub(super) fn unit_name(label: &str) -> String {
    if label.ends_with(".service") {
        label.to_owned()
    } else {
        format!("{label}.service")
    }
}

pub(super) fn unit_path(label: &str) -> Result<PathBuf, String> {
    Ok(user_home()?
        .join(".config/systemd/user")
        .join(unit_name(label)))
}

/// The file that defines the job.
pub(super) fn definition_path(label: &str) -> Result<PathBuf, String> {
    if is_mac() {
        plist_path(label)
    } else {
        unit_path(label)
    }
}

pub(super) const LAUNCHCTL: &str = "/bin/launchctl";
pub(super) const SYSTEMCTL: &str = "/usr/bin/systemctl";

pub(super) fn ctl(program: &str, args: &[&str]) -> Result<procs::Captured, String> {
    procs::run(Path::new(program), args, TOOL_LIMIT)
}

/// The pid of the service's process, `None` when the job is not running.
pub(super) fn service_pid(label: &str) -> Result<Option<u32>, String> {
    if is_mac() {
        let target = format!("{}/{label}", domain());
        let out = ctl(LAUNCHCTL, &["print", &target])?;
        if !out.ok {
            return Ok(None);
        }
        let text = out.stdout_text();
        return Ok(text
            .lines()
            .filter_map(|l| l.trim().strip_prefix("pid = "))
            .find_map(|rest| rest.trim().parse::<u32>().ok()));
    }
    let unit = unit_name(label);
    let out = ctl(
        SYSTEMCTL,
        &["--user", "show", "-p", "MainPID", "--value", &unit],
    )?;
    Ok(out
        .stdout_text()
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|pid| *pid != 0))
}

/// Whether launchd (or systemd) knows the job.
pub(super) fn is_loaded(label: &str) -> Result<bool, String> {
    if is_mac() {
        let target = format!("{}/{label}", domain());
        return Ok(ctl(LAUNCHCTL, &["print", &target])?.ok);
    }
    let unit = unit_name(label);
    let out = ctl(SYSTEMCTL, &["--user", "is-active", &unit])?;
    Ok(out.stdout_text().trim() == "active")
}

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

/// Stop the job. launchd sends SIGTERM and waits `ExitTimeOut` before it would send
/// SIGKILL, so [`stop_time_ok`] runs first. `bootout` and `systemctl stop` wait for the
/// process to exit, so `limit` must cover the whole stop window. An error here does not
/// mean the stop did not start: the caller waits for the process either way.
pub(super) fn stop(label: &str, limit: Duration) -> Result<(), String> {
    let out = if is_mac() {
        let target = format!("{}/{label}", domain());
        procs::run(Path::new(LAUNCHCTL), &["bootout", &target], limit)?
    } else {
        let unit = unit_name(label);
        procs::run(Path::new(SYSTEMCTL), &["--user", "stop", &unit], limit)?
    };
    if out.ok {
        Ok(())
    } else {
        Err(format!("the service did not stop: {}", out.stderr.trim()))
    }
}

/// Queue a start that runs once the stopping process has exited. systemd holds the start
/// job until the stop job ends; launchd has no such queue.
pub(super) fn start_queued(label: &str) -> Result<(), String> {
    if is_mac() {
        return Err("launchd cannot queue a start while the job is still stopping".into());
    }
    let unit = unit_name(label);
    let out = ctl(SYSTEMCTL, &["--user", "start", "--no-block", &unit])?;
    if out.ok {
        Ok(())
    } else {
        Err(format!("cannot queue a start: {}", out.stderr.trim()))
    }
}

/// The command a person runs to start the job.
pub(super) fn start_command(label: &str) -> String {
    if is_mac() {
        let plist = plist_path(label)
            .map_or_else(|_| format!("<{label}.plist>"), |p| p.display().to_string());
        format!(
            "launchctl bootstrap {d} {plist}; launchctl kickstart {d}/{label}",
            d = domain()
        )
    } else {
        format!("systemctl --user start {}", unit_name(label))
    }
}

/// Load the job and run it now. On macOS `bootstrap` only loads the job: `RunAtLoad` and
/// `KeepAlive` are not demand, and while launchd holds the GUI domain in on-demand-only
/// mode (it does so overnight on an idle Mac, inside the upgrade window) it logs
/// "pending spawn, domain in on-demand-only mode" and never starts the process. The
/// 2026-11-29 auto upgrade left the primary stopped that way, for the new build and
/// then for the old one. `kickstart` is demand, so launchd spawns at once. It has no
/// `-k`: a job that already runs keeps its process, nothing is killed.
pub(super) fn start(label: &str) -> Result<(), String> {
    let out = if is_mac() {
        let plist = plist_path(label)?;
        let text = plist.to_str().ok_or("plist path is not UTF-8")?;
        super::service_jobfile::bootstrap_macos(label, text)?;
        return kickstart(label);
    } else {
        let unit = unit_name(label);
        ctl(SYSTEMCTL, &["--user", "start", &unit])?
    };
    if out.ok {
        Ok(())
    } else {
        Err(format!("the service did not start: {}", out.stderr.trim()))
    }
}

/// Ask the service manager to run the loaded job now, without ending a process that runs.
/// On macOS this is `launchctl kickstart` with no `-k`, the one start launchd honours in
/// on-demand-only mode. On Linux it is `systemctl --user start`.
pub(super) fn kickstart(label: &str) -> Result<(), String> {
    let out = if is_mac() {
        let target = format!("{}/{label}", domain());
        let out = ctl(LAUNCHCTL, &["kickstart", &target])?;
        // A job that launchd spawned already counts as started; the verify checks it.
        if out.ok || service_pid(label)?.is_some_and(procs::alive) {
            return Ok(());
        }
        return Err(format!("the service did not start: {}", out.stderr.trim()));
    } else {
        let unit = unit_name(label);
        ctl(SYSTEMCTL, &["--user", "start", &unit])?
    };
    if out.ok {
        Ok(())
    } else {
        Err(format!("the service did not start: {}", out.stderr.trim()))
    }
}

pub(super) fn plist_buddy(plist: &Path, command: &str) -> Result<procs::Captured, String> {
    let text = plist.to_str().ok_or("plist path is not UTF-8")?;
    procs::run(Path::new(PLIST_BUDDY), &["-c", command, text], TOOL_LIMIT)
}

/// The first program argument the job runs.
pub(super) fn program_of(label: &str) -> Result<PathBuf, String> {
    let path = definition_path(label)?;
    if is_mac() {
        let out = plist_buddy(&path, "Print :ProgramArguments:0")?;
        if !out.ok {
            return Err(format!("cannot read {}", path.display()));
        }
        return Ok(PathBuf::from(out.stdout_text().trim()));
    }
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    text.lines()
        .find_map(|l| l.trim().strip_prefix("ExecStart="))
        .and_then(|rest| rest.split_whitespace().next())
        .map(PathBuf::from)
        .ok_or_else(|| format!("{} has no ExecStart", path.display()))
}

/// The environment `LASTDB_HOME` of the job, when it sets one.
pub(super) fn home_of(label: &str) -> Option<PathBuf> {
    let path = definition_path(label).ok()?;
    if is_mac() {
        let out = plist_buddy(&path, "Print :EnvironmentVariables:LASTDB_HOME").ok()?;
        return out.ok.then(|| PathBuf::from(out.stdout_text().trim()));
    }
    let text = std::fs::read_to_string(&path).ok()?;
    text.lines()
        .find_map(|l| l.trim().strip_prefix("Environment=LASTDB_HOME="))
        .map(|rest| PathBuf::from(rest.trim_matches('"')))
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

fn xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// The LaunchAgent of contract section 11.
pub(super) fn render_plist(label: &str, home: &Path, exit_timeout: u64) -> String {
    let h = xml(&home.display().to_string());
    let label = xml(label);
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>{label}</string>\n<key>ProgramArguments</key><array><string>{h}/current/lastdbd</string></array>\n<key>EnvironmentVariables</key><dict><key>LASTDB_HOME</key><string>{h}</string></dict>\n<key>KeepAlive</key><true/>\n<key>RunAtLoad</key><true/>\n<key>ExitTimeOut</key><integer>{exit_timeout}</integer>\n<key>StandardOutPath</key><string>{h}/logs/lastdbd.out.log</string>\n<key>StandardErrorPath</key><string>{h}/logs/lastdbd.err.log</string>\n</dict></plist>\n"
    )
}

/// The systemd user unit of contract section 11.
pub(super) fn render_unit(home: &Path, stop_secs: u64) -> Result<String, String> {
    let h = home.display().to_string();
    if h.contains(|c: char| c.is_whitespace() || c == '%' || c == '"' || c == '\\') {
        return Err("a systemd unit cannot hold this home path; use a path without spaces".into());
    }
    Ok(format!(
        "[Unit]\nDescription=LastDB node\n\n[Service]\nExecStart={h}/current/lastdbd\nEnvironment=LASTDB_HOME={h}\nRestart=always\nTimeoutStopSec={stop_secs}\nStandardOutput=append:{h}/logs/lastdbd.out.log\nStandardError=append:{h}/logs/lastdbd.err.log\n\n[Install]\nWantedBy=default.target\n"
    ))
}

/// Write the job file for a new service and make the init system read it.
pub(super) fn write_definition(label: &str, home: &Path, stop_secs: u64) -> Result<(), String> {
    if !valid_label(label) {
        return Err("invalid service label".into());
    }
    let path = definition_path(label)?;
    let text = if is_mac() {
        render_plist(label, home, (stop_secs + 60).min(LAUNCHD_EXIT_TIMEOUT_MAX))
    } else {
        render_unit(home, stop_secs + 60)?
    };
    std::fs::create_dir_all(home.join(disk_format::layout::LOGS_DIR))
        .map_err(|e| format!("cannot create the logs folder: {e}"))?;
    super::state::atomic_write(&path, text.as_bytes(), 0o644)?;
    if !is_mac() {
        ctl(SYSTEMCTL, &["--user", "daemon-reload"])?;
    }
    Ok(())
}
