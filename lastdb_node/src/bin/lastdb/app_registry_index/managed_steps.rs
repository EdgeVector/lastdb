//! Install steps. An unrestricted app runs them as before.
//!
//! A restricted app never receives the owner socket (`folddb.sock`) or `<home>/apps.sock`.
//! On macOS, restricted steps always run inside the deny-only Seatbelt boundary.
//! `prepare` gets write access to `stage/source` and no LastDB socket; registered
//! steps (`probe`, `post_install`) keep `current/source` read-only and receive
//! `LASTDB_APP` alongside their bound external per-app capability socket.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use super::managed_manifest::{InstallPlan, InstallStep};
use super::str_err;
use crate::app_run::{self, AppPaths, AppSandboxContext, ENV_BOUND_APP_SOCKETS};
use crate::app_sandbox::{self, SandboxSpec, ENV_IN_APP_SANDBOX};

const PASS: &str = "HOME PATH TMPDIR USER LOGNAME LASTDB_APPS_ROOT LANG LAST_STACK_APPS_OFF LASTDB_IN_APP_SANDBOX LASTDB_DISABLE_APP_SANDBOX LASTDB_BOUND_APP_SOCKETS";

/// Step output of the background updater, one file per app, next to `current`.
const STEP_LOG_FILE: &str = "last-steps.log";
/// The step log is cleared before a pass that finds it larger than this.
const STEP_LOG_MAX_BYTES: u64 = 1024 * 1024;
/// How many trailing lines of the step log a failed step's error carries.
const STEP_LOG_TAIL_LINES: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StepPhase {
    Prepare,
    Registered,
    Uninstall,
}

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

/// Run `prepare`, `probe`, `post_install`, or `uninstall`. `restricted` follows the listing.
pub(super) fn steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
    phase: StepPhase,
) -> Result<(), String> {
    let log = if registry_poll() {
        Some(step_log(app)?)
    } else {
        None
    };
    run_steps(source, home, app, list, restricted, phase, log.as_deref())
}

/// Run steps while always capturing stdout/stderr into `<app_root>/last-steps.log`
/// so status/health checks and revocation cleanup never pollute caller stdout or stderr.
pub(super) fn steps_quiet(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
    phase: StepPhase,
) -> Result<(), String> {
    let log = step_log(app)?;
    run_steps(source, home, app, list, restricted, phase, Some(&log))
}

struct StepInvoke<'a> {
    source: &'a Path,
    home: &'a Path,
    app: &'a str,
    restricted: bool,
    phase: StepPhase,
    log: Option<&'a Path>,
}

fn run_steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    restricted: bool,
    phase: StepPhase,
    log: Option<&Path>,
) -> Result<(), String> {
    let invoke = StepInvoke {
        source,
        home,
        app,
        restricted,
        phase,
        log,
    };
    for step in list {
        run(&invoke, step)?;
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

fn run(invoke: &StepInvoke<'_>, step: &InstallStep) -> Result<(), String> {
    let (mut cmd, _probe_home) = command(invoke, step)?;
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
                log_tail(invoke.log)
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
                log_tail(invoke.log)
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

fn command(
    invoke: &StepInvoke<'_>,
    step: &InstallStep,
) -> Result<(Command, Option<ProbeHomeGuard>), String> {
    let paths = if invoke.restricted {
        Some(app_paths(invoke.home, invoke.app, invoke.phase)?)
    } else {
        None
    };
    let (mut cmd, sandboxed) = match &paths {
        Some(step_paths) => {
            let apps_root = super::managed::apps_root()?;
            let bound_socket = (invoke.phase == StepPhase::Registered
                && step_paths.ctx.paths.bound)
                .then_some(step_paths.ctx.paths.socket.as_path());
            let spec = SandboxSpec {
                home: invoke.home,
                socket: bound_socket,
                apps_root: &apps_root,
                app_data: &step_paths.ctx.paths.data_dir,
                extra_sockets: &step_paths.ctx.extra_sockets,
                extra_writable_dirs: &step_paths.ctx.extra_writable_dirs,
                launcher_socket_dir: None,
                allow_app_bind_children: false,
                install_source: (invoke.phase == StepPhase::Prepare).then_some(invoke.source),
                step_log: invoke.log,
            };
            app_sandbox::command(OsStr::new(&step.argv[0]), &spec)?
        }
        None => (Command::new(&step.argv[0]), false),
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }
    cmd.args(&step.argv[1..])
        .current_dir(invoke.source)
        .env_clear();
    cmd.stdin(Stdio::null());
    if let Some(log) = invoke.log {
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
    if let Some(step_paths) = &paths {
        configure_restricted_env(&mut cmd, step_paths, invoke.app, invoke.phase, sandboxed);
    } else {
        let sock = lastdb_node::lastdb_uds::socket_path(invoke.home);
        cmd.env("LASTDB_HOME", invoke.home)
            .env("LASTDB_DATA_DIR", invoke.home)
            .env("LASTDB_SOCKET", &sock);
    }
    cmd.env("LASTDB_APP_ID", invoke.app)
        .env("LASTDB_APP_SOURCE_DIR", invoke.source)
        .env("LAST_STACK_SETUP_PRESERVE_SERVICES", "1");
    if let Some(sha) = super::managed_tarball::read_installed_sha(invoke.source) {
        cmd.env("LASTDB_APP_SHA", sha);
    }
    Ok((cmd, paths.map(|p| p.probe_home)))
}

fn configure_restricted_env(
    cmd: &mut Command,
    step_paths: &StepPaths,
    app: &str,
    phase: StepPhase,
    sandboxed: bool,
) {
    cmd.env("LASTDB_HOME", step_paths.probe_home.path())
        .env("LASTDB_DATA_DIR", step_paths.probe_home.path())
        .env("LASTDB_APP_DATA", &step_paths.ctx.paths.data_dir)
        .env("TMPDIR", &step_paths.tmp)
        .env_remove("LASTDB_SOCKET")
        .env_remove("FOLDDB_SOCKET_PATH");
    if phase == StepPhase::Registered {
        cmd.env("LASTDB_APP", app);
        if step_paths.ctx.paths.bound || !sandboxed {
            cmd.env("LASTDB_SOCKET_PATH", &step_paths.ctx.paths.socket);
        } else {
            cmd.env_remove("LASTDB_SOCKET_PATH");
        }
        if let Some(bound_sockets) = &step_paths.ctx.bound_sockets_env {
            cmd.env(ENV_BOUND_APP_SOCKETS, bound_sockets);
        }
    } else {
        cmd.env_remove("LASTDB_SOCKET_PATH")
            .env_remove(ENV_BOUND_APP_SOCKETS);
    }
    if sandboxed {
        cmd.env(ENV_IN_APP_SANDBOX, "1");
    }
}

struct ProbeHomeGuard(PathBuf);

impl ProbeHomeGuard {
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ProbeHomeGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_probe_home() -> Result<ProbeHomeGuard, String> {
    let probe_home =
        PathBuf::from("/tmp").join(format!("lastdb-probe-{}", uuid::Uuid::new_v4().simple()));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
        .create(&probe_home)
        .map_err(|error| format!("could not create {}: {error}", probe_home.display()))?;
    let guard = ProbeHomeGuard(probe_home);
    let ok = std::fs::symlink_metadata(guard.path())
        .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink());
    if !ok {
        return Err(format!(
            "probe home must be a directory and not a symlink: {}",
            guard.path().display()
        ));
    }
    Ok(guard)
}

struct StepPaths {
    ctx: AppSandboxContext,
    tmp: PathBuf,
    probe_home: ProbeHomeGuard,
}

fn app_paths(home: &Path, app: &str, phase: StepPhase) -> Result<StepPaths, String> {
    let mut ctx = if phase == StepPhase::Registered {
        app_run::resolve_sandbox_context(home, app, app, None, true)?
    } else {
        let data_dir = super::managed::app_root(app)?.join("data");
        AppSandboxContext {
            paths: AppPaths {
                socket: home.join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME),
                data_dir,
                bound: false,
            },
            extra_sockets: Vec::new(),
            extra_writable_dirs: Vec::new(),
            bound_sockets_env: None,
        }
    };
    let tmp = ctx.paths.data_dir.join("tmp");
    std::fs::create_dir_all(&tmp)
        .map_err(|error| format!("could not create {}: {error}", tmp.display()))?;
    let probe_home = create_probe_home()?;
    #[cfg(unix)]
    if phase == StepPhase::Registered && ctx.paths.bound {
        let probe_sock = probe_home
            .path()
            .join(lastdb_node::lastdb_uds::SOCKET_FILE_NAME);
        std::os::unix::fs::symlink(&ctx.paths.socket, &probe_sock)
            .map_err(|error| format!("could not link {}: {error}", probe_sock.display()))?;
    }
    ctx.extra_writable_dirs
        .push(probe_home.path().to_path_buf());
    Ok(StepPaths {
        ctx,
        tmp,
        probe_home,
    })
}
