//! Deny-only macOS Seatbelt boundary for registry-installed apps.
//!
//! Launches and install steps keep `(allow default)` so compilers, runtimes,
//! network access, `/tmp`, and user workspace files work normally, while
//! `(deny job-creation)` blocks `launchd` job registration, `<home>` (and
//! `~/.lastdb`) state and sockets are isolated, sensitive user credentials and
//! registry state (`~/.ssh`, `~/.aws`, `~/.gnupg`, `~/Library/Keychains`,
//! `~/.config/lastdb`, `~/.local/state/lastdb-app-registry`, sibling apps) are
//! unreadable, and persistence / `PATH` / dotfile hijack targets are write-denied.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

#[path = "app_sandbox_paths.rs"]
mod paths;
#[cfg(target_os = "macos")]
#[path = "app_sandbox/rules.rs"]
mod rules;
#[cfg(target_os = "macos")]
#[path = "app_sandbox/skill_rules.rs"]
mod skill_rules;

#[cfg(target_os = "macos")]
use paths::ensure_protected_dirs;
use paths::{canonical_path, user_home_dirs, validated_path_str};

pub(crate) const ENV_IN_APP_SANDBOX: &str =
    lastdb_api::LaunchEnvironment::LASTDB_IN_APP_SANDBOX;
pub(crate) const ENV_DISABLE_APP_SANDBOX: &str = "LASTDB_DISABLE_APP_SANDBOX";

/// Paths describing the boundary for one registry app invocation.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) struct SandboxSpec<'a> {
    pub(crate) home: &'a Path,
    pub(crate) app_id: &'a str,
    pub(crate) socket: Option<&'a Path>,
    pub(crate) apps_root: &'a Path,
    pub(crate) app_data: &'a Path,
    pub(crate) dependency_apps: &'a [String],
    /// Bound data folder of each declared dependency.
    pub(crate) dependency_data: &'a [PathBuf],
    pub(crate) extra_sockets: &'a [PathBuf],
    pub(crate) launcher_socket_dir: Option<&'a Path>,
    pub(crate) allow_app_bind_children: bool,
    pub(crate) allow_sibling_manifests: bool,
    pub(crate) allow_agent_skill_discovery: bool,
    pub(crate) install_source: Option<&'a Path>,
    pub(crate) step_log: Option<&'a Path>,
}

/// True when `a` and `b` resolve to the same canonical path.
pub(crate) fn same_canonical_path(a: &Path, b: &Path) -> bool {
    canonical_path(a) == canonical_path(b)
}

/// True when `socket` resolves outside `home` (and outside `~/.lastdb` for every resolved user home).
pub(crate) fn is_external_socket(home: &Path, socket: &Path) -> bool {
    let home = canonical_path(home);
    let socket = canonical_path(socket);
    if socket == home || socket.starts_with(&home) {
        return false;
    }
    for default_home in default_user_lastdb_homes() {
        if socket == default_home || socket.starts_with(&default_home) {
            return false;
        }
    }
    true
}

pub(crate) fn disabled() -> bool {
    env_flag(ENV_DISABLE_APP_SANDBOX)
}

#[cfg(target_os = "macos")]
pub(crate) fn allow_home_app_socket_fallback() -> bool {
    disabled()
}

#[cfg(not(target_os = "macos"))]
pub(crate) const fn allow_home_app_socket_fallback() -> bool {
    true
}

/// True when this process already runs inside an active macOS Seatbelt profile
/// (verified via kernel `sandbox_check`), or when the explicit owner escape
/// hatch env var is set. Never trusts spoofable `LASTDB_IN_APP_SANDBOX`.
pub(crate) fn active_or_disabled() -> bool {
    disabled() || caller_is_sandboxed()
}

pub(super) fn default_user_lastdb_homes() -> Vec<PathBuf> {
    user_home_dirs()
        .into_iter()
        .map(|uh| canonical_path(&uh.join(".lastdb")))
        .collect()
}

fn validate_outside_homes(home: &Path, app_data: &Path, apps_root: &Path) -> Result<(), String> {
    validated_path_str(home)?;
    validated_path_str(app_data)?;
    validated_path_str(apps_root)?;
    if app_data == home || app_data.starts_with(home) {
        return Err(format!(
            "the app data folder must stay outside the LastDB home: {}",
            app_data.display()
        ));
    }
    for default_home in default_user_lastdb_homes() {
        if app_data == default_home || app_data.starts_with(&default_home) {
            return Err(format!(
                "the app data folder must stay outside ~/.lastdb: {}",
                app_data.display()
            ));
        }
    }
    Ok(())
}

/// Build the child `Command`, wrapping it in macOS `sandbox-exec` unless
/// Seatbelt is explicitly disabled or already active AND isolating `home`.
#[cfg(target_os = "macos")]
pub(crate) fn command(program: &OsStr, spec: &SandboxSpec<'_>) -> Result<(Command, bool), String> {
    let home = canonical_path(spec.home);
    let app_data = canonical_path(spec.app_data);
    let apps_root = canonical_path(spec.apps_root);
    validate_outside_homes(&home, &app_data, &apps_root)?;
    if disabled() {
        return Ok((Command::new(program), false));
    }
    if caller_is_sandboxed() {
        verify_active_sandbox_isolates_home(&home, &apps_root)?;
        return Ok((Command::new(program), true));
    }
    ensure_protected_dirs()?;
    let rule_lines = rules::build_rules(spec, &home, &app_data, &apps_root)?;
    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.arg("-p").arg(rule_lines.join("\n")).arg(program);
    Ok((cmd, true))
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn command(program: &OsStr, spec: &SandboxSpec<'_>) -> Result<(Command, bool), String> {
    let home = canonical_path(spec.home);
    let app_data = canonical_path(spec.app_data);
    let apps_root = canonical_path(spec.apps_root);
    validate_outside_homes(&home, &app_data, &apps_root)?;
    Ok((Command::new(program), false))
}

fn env_flag(name: &str) -> bool {
    std::env::var_os(name).as_deref() == Some(OsStr::new("1"))
}

#[cfg(target_os = "macos")]
extern "C" {
    fn sandbox_check(
        pid: libc::pid_t,
        operation: *const libc::c_char,
        kind: libc::c_int,
        ...
    ) -> libc::c_int;
}

#[cfg(target_os = "macos")]
pub(crate) fn caller_is_sandboxed() -> bool {
    // SAFETY: a null operation is the documented "is it sandboxed" query.
    unsafe { sandbox_check(libc::getpid(), std::ptr::null(), 0) != 0 }
}

#[cfg(not(target_os = "macos"))]
pub(crate) const fn caller_is_sandboxed() -> bool {
    false
}

#[cfg(target_os = "macos")]
fn verify_active_sandbox_isolates_home(home: &Path, apps_root: &Path) -> Result<(), String> {
    const SANDBOX_FILTER_PATH: libc::c_int = 1;
    let check_denied = |target: &Path, op: &std::ffi::CStr| -> Result<bool, String> {
        let text = validated_path_str(target)?;
        let c_path =
            std::ffi::CString::new(text).map_err(|_| "invalid sandbox check path".to_owned())?;
        // SAFETY: `op` and `c_path` are valid NUL-terminated C strings for `SANDBOX_FILTER_PATH`.
        let rc = unsafe {
            sandbox_check(
                libc::getpid(),
                op.as_ptr(),
                SANDBOX_FILTER_PATH,
                c_path.as_ptr(),
            )
        };
        Ok(rc > 0)
    };
    let read_denied = check_denied(
        &home.join(disk_format::layout::IDENTITY_KEY_FILE),
        c"file-read-data",
    )?;
    let write_denied = check_denied(&home.join("lastdbd.lock"), c"file-write-data")?;
    let private_lists_denied = check_denied(
        &apps_root.join(disk_format::layout::PRIVATE_LISTS_FILE),
        c"file-read-data",
    )?;
    let socket_denied = read_denied
        && write_denied
        && private_lists_denied
        && std::os::unix::net::UnixStream::connect(
            home.join(lastdb_node::lastdb_uds::SOCKET_FILE_NAME),
        )
        .is_err_and(|err| {
            matches!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
            )
        });
    if socket_denied {
        Ok(())
    } else {
        Err(
            "an outer macOS Seatbelt sandbox is active that does not isolate the LastDB home; run outside the outer sandbox or set LASTDB_DISABLE_APP_SANDBOX=1"
                .into(),
        )
    }
}
