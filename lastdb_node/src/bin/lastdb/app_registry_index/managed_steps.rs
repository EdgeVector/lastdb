//! Install steps. Every managed app step runs restricted.
//!
//! No install, probe, post_install, or uninstall step ever receives the owner
//! socket (`owner.sock`), `<home>/apps.sock` (on macOS), or `LASTDB_HOME = <home>`.
//! On macOS, steps always run inside the deny-only Seatbelt boundary.
//! `prepare` gets write access to `stage/source` and no LastDB socket; registered
//! steps (`probe`, `post_install`) keep `current/source` read-only and receive
//! `LASTDB_APP` alongside their bound external per-app capability socket.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use super::managed_manifest::{InstallPlan, InstallStep};
use super::str_err;
use crate::app_run::{self, AppSandboxContext, ENV_BOUND_APP_SOCKETS};
use crate::app_sandbox::{self, SandboxSpec, ENV_IN_APP_SANDBOX};
use lastdb_api::LaunchEnvironment;

#[path = "managed_step_log.rs"]
mod log_file;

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

pub(super) fn consent_summary_pretty(
    plan: &InstallPlan,
    access: Option<&app_identity_crypto::Access>,
) -> Result<String, String> {
    match access {
        Some(access) => {
            #[derive(serde::Serialize)]
            struct Summary<'a> {
                access: &'a app_identity_crypto::Access,
                install: &'a InstallPlan,
            }
            serde_json::to_string_pretty(&Summary {
                access,
                install: plan,
            })
            .map_err(str_err)
        }
        None => serde_json::to_string_pretty(plan).map_err(str_err),
    }
}

/// The background updater never accepts an install, so it names the app once
/// instead of printing the whole plan on every pass.
pub(super) fn print_install_consent(
    plan: &InstallPlan,
    app_id: &str,
    publisher_key: &str,
    access: Option<&app_identity_crypto::Access>,
) -> Result<(), String> {
    if registry_poll() {
        eprintln!(
            "Install consent needed for {app_id} (publisher {publisher_key}); review it with 'lastdb app upgrade {app_id}'"
        );
    } else {
        let pretty = consent_summary_pretty(plan, access)?;
        eprintln!("Install consent for {app_id} (publisher {publisher_key}): {pretty}");
    }
    Ok(())
}

/// Run `prepare`, `probe`, `post_install`, or `uninstall` restricted.
pub(super) fn steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    phase: StepPhase,
) -> Result<(), String> {
    let log = if registry_poll() {
        Some(step_log(app)?)
    } else {
        None
    };
    run_steps(source, home, app, list, phase, log.as_deref())
}

/// Run steps while always capturing stdout/stderr into `<app_root>/last-steps.log`
/// so status/health checks and revocation cleanup never pollute caller stdout or stderr.
pub(super) fn steps_quiet(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    phase: StepPhase,
) -> Result<(), String> {
    let log = step_log(app)?;
    run_steps(source, home, app, list, phase, Some(&log))
}

struct StepInvoke<'a> {
    source: &'a Path,
    home: &'a Path,
    app: &'a str,
    phase: StepPhase,
    log: Option<&'a Path>,
}

fn run_steps(
    source: &Path,
    home: &Path,
    app: &str,
    list: &[InstallStep],
    phase: StepPhase,
    log: Option<&Path>,
) -> Result<(), String> {
    let invoke = StepInvoke {
        source,
        home,
        app,
        phase,
        log,
    };
    for step in list {
        run(&invoke, step)?;
    }
    Ok(())
}

fn step_log(app: &str) -> Result<PathBuf, String> {
    let log_dir = if app_sandbox::caller_is_sandboxed() {
        let same_app = std::env::var("LASTDB_APP").as_deref() == Ok(app)
            || std::env::var("LASTDB_APP_ID").as_deref() == Ok(app);
        let base = same_app
            .then(|| std::env::var_os("LASTDB_APP_DATA"))
            .flatten()
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .filter(|p| p.is_absolute());
        match base {
            Some(data_dir) => data_dir.join("tmp"),
            None => super::managed::app_root(app)?.join("data").join("tmp"),
        }
    } else {
        super::managed::app_root(app)?
    };
    std::fs::create_dir_all(&log_dir).map_err(str_err)?;
    let dir_meta = std::fs::symlink_metadata(&log_dir).map_err(str_err)?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err("managed step log directory must be a real directory".into());
    }
    let path = log_dir.join(STEP_LOG_FILE);
    log_file::prepare_append(&path, STEP_LOG_MAX_BYTES)?;
    Ok(path)
}

fn log_tail(log: Option<&Path>) -> String {
    let Some(text) = log.and_then(|p| log_file::read_tail(p, STEP_LOG_MAX_BYTES).ok()) else {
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

/// The app, the phase and the whole command of a step, for an error.
fn describe(invoke: &StepInvoke<'_>, step: &InstallStep) -> String {
    let phase = match invoke.phase {
        StepPhase::Prepare => "prepare",
        StepPhase::Registered => "probe or post_install",
        StepPhase::Uninstall => "uninstall",
    };
    format!(
        "app '{}', {phase} step `{}`",
        invoke.app,
        step.argv.join(" ")
    )
}

/// A bare program name that no directory of `PATH` holds. A name with a slash is a path, and
/// the spawn reports it.
fn missing_program(program: &str) -> Option<&str> {
    if program.contains('/') {
        return None;
    }
    let path = std::env::var_os("PATH")?;
    let found = std::env::split_paths(&path).any(|dir| dir.join(program).is_file());
    (!found).then_some(program)
}

/// Exit status 127 is the shell's "command not found".
fn not_found_hint(code: Option<i32>) -> &'static str {
    if code == Some(127) {
        "; exit status 127 means a program this step runs is not on PATH"
    } else {
        ""
    }
}

fn run(invoke: &StepInvoke<'_>, step: &InstallStep) -> Result<(), String> {
    let what = describe(invoke, step);
    if let Some(program) = missing_program(&step.argv[0]) {
        return Err(format!(
            "install step {program} cannot run: the program '{program}' is not on PATH ({what})"
        ));
    }
    let (mut cmd, _probe_home) = command(invoke, step)?;
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("cannot run {}: {e} ({what})", step.argv[0]))?;
    let start = Instant::now();
    loop {
        if let Some(st) = child.try_wait().map_err(str_err)? {
            if st.code().is_some_and(|c| step.accept_exit.contains(&c)) {
                break;
            }
            return Err(format!(
                "install step {} exited {st} ({what}{}){}",
                step.argv[0],
                not_found_hint(st.code()),
                log_tail(invoke.log)
            ));
        }
        if start.elapsed() >= Duration::from_millis(step.timeout_ms) {
            #[cfg(unix)]
            let _ = Command::new("/bin/kill")
                .args(["-KILL", &format!("-{}", child.id())])
                .output();
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "install step {} exceeded {} ms ({what}){}",
                step.argv[0],
                step.timeout_ms,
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
) -> Result<(Command, ProbeHomeGuard), String> {
    let step_paths = app_paths(invoke.home, invoke.app, invoke.phase)?;
    let apps_root = super::managed::apps_root()?;
    // Hold the validated file before constructing any permission for its path.
    let log = invoke.log.map(log_file::append).transpose()?;
    let bound_socket = (invoke.phase == StepPhase::Registered && step_paths.ctx.paths.bound)
        .then_some(step_paths.ctx.paths.socket.as_path());
    let spec = SandboxSpec {
        home: invoke.home,
        app_id: invoke.app,
        socket: bound_socket,
        apps_root: &apps_root,
        app_data: &step_paths.ctx.paths.data_dir,
        dependency_apps: &step_paths.ctx.dependency_apps,
        dependency_data: &step_paths.ctx.dependency_data,
        extra_sockets: &step_paths.ctx.extra_sockets,
        launcher_socket_dir: None,
        allow_app_bind_children: false,
        allow_sibling_manifests: false,
        allow_agent_skill_discovery: false,
        install_source: (invoke.phase == StepPhase::Prepare).then_some(invoke.source),
        step_log: invoke.log,
    };
    let (mut cmd, sandboxed) = app_sandbox::command(OsStr::new(&step.argv[0]), &spec)?;
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }
    cmd.args(&step.argv[1..])
        .current_dir(invoke.source)
        .env_clear();
    cmd.stdin(Stdio::null());
    if let Some(file) = log {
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
    configure_restricted_env(&mut cmd, &step_paths, invoke.app, invoke.phase, sandboxed);
    cmd.env("LASTDB_APP_ID", invoke.app)
        .env("LASTDB_APP_SOURCE_DIR", invoke.source)
        .env("LAST_STACK_SETUP_PRESERVE_SERVICES", "1");
    if let Some(sha) = super::managed_tarball::read_installed_sha(invoke.source) {
        cmd.env("LASTDB_APP_SHA", sha);
    }
    Ok((cmd, step_paths.probe_home))
}

fn configure_restricted_env(
    cmd: &mut Command,
    step_paths: &StepPaths,
    app: &str,
    phase: StepPhase,
    sandboxed: bool,
) {
    cmd.env(LaunchEnvironment::LASTDB_HOME, step_paths.probe_home.path())
        // The hook starts with a cleared environment and a disposable home.
        .env("LASTDB_TELEMETRY", "off")
        .env("LASTDB_DATA_DIR", step_paths.probe_home.path())
        .env(
            LaunchEnvironment::LASTDB_APP_DATA,
            &step_paths.ctx.paths.data_dir,
        )
        .env(LaunchEnvironment::TMPDIR, &step_paths.tmp)
        .env_remove("LASTDB_SOCKET");
    if phase == StepPhase::Registered {
        cmd.env(LaunchEnvironment::LASTDB_APP, app);
        if step_paths.has_access
            && (step_paths.ctx.paths.bound || app_sandbox::allow_home_app_socket_fallback())
        {
            cmd.env(
                LaunchEnvironment::LASTDB_SOCKET_PATH,
                &step_paths.ctx.paths.socket,
            );
        } else {
            cmd.env_remove(LaunchEnvironment::LASTDB_SOCKET_PATH);
        }
        if let Some(bound_sockets) = &step_paths.ctx.bound_sockets_env {
            cmd.env(ENV_BOUND_APP_SOCKETS, bound_sockets);
        }
    } else {
        cmd.env_remove(LaunchEnvironment::LASTDB_SOCKET_PATH)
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
    has_access: bool,
}

fn app_paths(home: &Path, app: &str, phase: StepPhase) -> Result<StepPaths, String> {
    let has_access = phase == StepPhase::Registered
        && super::managed::app_root(app)
            .and_then(|root| super::managed::receipt(&root.join("current")))
            .is_ok_and(|receipt| receipt.listing.access.is_some());
    let ctx = if has_access {
        app_run::resolve_sandbox_context(home, app, app, None, true)?
    } else {
        app_run::unbound_sandbox_context(home, app)?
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
    Ok(StepPaths {
        ctx,
        tmp,
        probe_home,
        has_access,
    })
}
