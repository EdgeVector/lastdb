//! Install steps. An unrestricted app runs them as before.
//!
//! A restricted app does not receive the owner socket or `LASTDB_APP`.
//! On macOS, when bound to an external per-app socket, steps run inside the
//! minimal deny-only Seatbelt boundary.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use super::managed_manifest::{InstallPlan, InstallStep};
use super::str_err;
use crate::app_run::{self, AppSandboxContext, ENV_BOUND_APP_SOCKETS};
use crate::app_sandbox::{self, SandboxSpec, ENV_IN_APP_SANDBOX};

const PASS: &str = "HOME PATH TMPDIR USER LOGNAME LASTDB_APPS_ROOT LANG LAST_STACK_APPS_OFF LASTDB_IN_APP_SANDBOX LASTDB_DISABLE_APP_SANDBOX LASTDB_BOUND_APP_SOCKETS";

/// Step output of the background updater, one file per app, next to `current`.
const STEP_LOG_FILE: &str = "last-steps.log";
/// The step log is cleared before a pass that finds it larger than this.
const STEP_LOG_MAX_BYTES: u64 = 1024 * 1024;
/// How many trailing lines of the step log a failed step's error carries.
const STEP_LOG_TAIL_LINES: usize = 20;

/// True inside the background updater (the LaunchAgent sets this variable).
pub(super) fn registry_poll() -> bool {
    std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1")
}

/// The background updater never accepts an install, so it names the app once
/// instead of printing the whole plan on every pass.
pub(super) fn print_install_consent(
    plan: &InstallPlan,
    app_id: &str,
    publisher_key: &str,
) -> Result<(), String> {
    if registry_poll() {
        eprintln!(
            "Install consent needed for {app_id} (publisher {publisher_key}); review it with 'lastdb app upgrade {app_id}'"
        );
    } else {
        let pretty = serde_json::to_string_pretty(plan).map_err(str_err)?;
        eprintln!("Install consent for {app_id} (publisher {publisher_key}): {pretty}");
    }
    Ok(())
}

/// Run `prepare`, `probe`, `post_install`, or `uninstall`. `restricted` follows the listing:
/// the app declares LastDB access. Timeouts, accepted exits, and errors stay
/// as they are.
///
/// Interactively, step output goes to this process's stderr. In the background
/// updater it goes to the app's bounded `last-steps.log` instead: the updater runs
/// probes on every pass, and their output had grown the LaunchAgent's stderr file
/// past a gigabyte. A failed step's error then carries the tail of that log.
pub(super) fn steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
) -> Result<(), String> {
    let log = if registry_poll() {
        Some(step_log(app)?)
    } else {
        None
    };
    run_steps(source, home, app, list, restricted, log.as_deref())
}

/// Run steps while always capturing stdout/stderr into `<app_root>/last-steps.log`
/// so status/health checks never pollute caller stdout or stderr.
pub(super) fn steps_quiet(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
) -> Result<(), String> {
    let log = step_log(app)?;
    run_steps(source, home, app, list, restricted, Some(&log))
}

fn run_steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
    log: Option<&Path>,
) -> Result<(), String> {
    for step in list {
        run(source, home, app, step, restricted, log)?;
    }
    Ok(())
}

fn step_log(app: &str) -> Result<PathBuf, String> {
    let root = super::managed::app_root(app)?;
    std::fs::create_dir_all(&root).map_err(str_err)?;
    let path = root.join(STEP_LOG_FILE);
    if std::fs::metadata(&path).is_ok_and(|m| m.len() > STEP_LOG_MAX_BYTES) {
        std::fs::write(&path, b"").map_err(str_err)?;
    }
    Ok(path)
}

/// The last lines of the step log, for a failed step's error.
fn log_tail(log: Option<&Path>) -> String {
    let Some(text) = log.and_then(|p| std::fs::read(p).ok()) else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&text);
    let lines: Vec<&str> = text.lines().collect();
    let tail = lines[lines.len().saturating_sub(STEP_LOG_TAIL_LINES)..].join("\n");
    format!(
        "; last output ({}):\n{tail}",
        log.map_or_else(String::new, |p| p.display().to_string())
    )
}

fn run(
    source: &Path,
    home: &Path,
    app: &str,
    step: &InstallStep,
    restricted: bool,
    log: Option<&Path>,
) -> Result<(), String> {
    let mut cmd = command(source, home, app, step, restricted, log)?;
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("cannot run {}: {e}", step.argv[0]))?;
    let start = Instant::now();
    loop {
        if let Some(st) = child.try_wait().map_err(str_err)? {
            if st.code().is_some_and(|c| step.accept_exit.contains(&c)) {
                break;
            }
            return Err(format!(
                "install step {} exited {st}{}",
                step.argv[0],
                log_tail(log)
            ));
        }
        if start.elapsed() >= Duration::from_secs(step.timeout_s) {
            #[cfg(unix)]
            let _ = Command::new("/bin/kill")
                .args(["-KILL", &format!("-{}", child.id())])
                .output();
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "install step {} exceeded {} seconds{}",
                step.argv[0],
                step.timeout_s,
                log_tail(log)
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

fn command(
    source: &Path,
    home: &Path,
    app: &str,
    step: &InstallStep,
    restricted: bool,
    log: Option<&Path>,
) -> Result<Command, String> {
    let paths = if restricted {
        Some(app_paths(home, app, source)?)
    } else {
        None
    };
    let (mut cmd, sandboxed) = match &paths {
        Some(step_paths) if step_paths.ctx.paths.bound => {
            let apps_root = super::managed::apps_root()?;
            let spec = SandboxSpec {
                home,
                socket: &step_paths.ctx.paths.socket,
                apps_root: &apps_root,
                app_data: &step_paths.ctx.paths.data_dir,
                extra_sockets: &step_paths.ctx.extra_sockets,
                extra_writable_dirs: &step_paths.ctx.extra_writable_dirs,
                install_source: Some(source),
                step_log: log,
            };
            app_sandbox::command(OsStr::new(&step.argv[0]), &spec)
        }
        _ => (Command::new(&step.argv[0]), false),
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }
    cmd.args(&step.argv[1..]).current_dir(source).env_clear();
    cmd.stdin(Stdio::null());
    if let Some(log) = log {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .map_err(|e| format!("could not open {}: {e}", log.display()))?;
        cmd.stdout(Stdio::from(file.try_clone().map_err(str_err)?))
            .stderr(Stdio::from(file));
    } else {
        cmd.stdout(Stdio::from(std::io::stderr()))
            .stderr(Stdio::inherit());
    }
    cmd.envs(
        PASS.split_whitespace()
            .filter_map(|k| Some((k, std::env::var_os(k)?))),
    );
    cmd.env("LASTDB_HOME", home).env("LASTDB_DATA_DIR", home);
    if let Some(step_paths) = &paths {
        cmd.env("LASTDB_SOCKET_PATH", &step_paths.ctx.paths.socket)
            .env("LASTDB_APP_DATA", &step_paths.ctx.paths.data_dir)
            .env("TMPDIR", &step_paths.tmp)
            .env_remove("LASTDB_SOCKET")
            .env_remove("FOLDDB_SOCKET_PATH");
        if let Some(bound_sockets) = &step_paths.ctx.bound_sockets_env {
            cmd.env(ENV_BOUND_APP_SOCKETS, bound_sockets);
        }
        if sandboxed {
            cmd.env(ENV_IN_APP_SANDBOX, "1");
        }
    } else {
        let sock = lastdb_node::lastdb_uds::socket_path(home);
        cmd.env("LASTDB_SOCKET", &sock);
    }
    cmd.env("LASTDB_APP_ID", app)
        .env("LASTDB_APP_SOURCE_DIR", source)
        .env("LAST_STACK_SETUP_PRESERVE_SERVICES", "1");
    // Listed commit for prepare scripts. Prefer this over `git rev-parse` when
    // the source came from a registry tarball (stub `.git` or no git history).
    if let Some(sha) = super::managed_tarball::read_installed_sha(source) {
        cmd.env("LASTDB_APP_SHA", sha);
    }
    Ok(cmd)
}

struct StepPaths {
    ctx: AppSandboxContext,
    tmp: PathBuf,
}

/// The per-app socket, data folder, and its `tmp`, created the way the launcher creates them.
fn app_paths(home: &Path, app: &str, source: &Path) -> Result<StepPaths, String> {
    let ctx = app_run::resolve_sandbox_context(home, app, app, None, true, Some(source))?;
    let tmp = ctx.paths.data_dir.join("tmp");
    std::fs::create_dir_all(&tmp)
        .map_err(|error| format!("could not create {}: {error}", tmp.display()))?;
    Ok(StepPaths { ctx, tmp })
}
