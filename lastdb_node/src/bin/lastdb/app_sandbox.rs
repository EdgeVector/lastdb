//! Minimal deny-only macOS Seatbelt boundary for registry-installed apps.
//!
//! Launches and restricted install steps keep `(allow default)` so compilers,
//! runtimes, network access, `/tmp`, and user workspace files work normally.
//! Only sensitive `<home>` state, `<home>/apps.sock`, other apps' bound
//! sockets, and writes to `<apps_root>` outside the app's own writable
//! directories are denied.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) const ENV_IN_APP_SANDBOX: &str = "LASTDB_IN_APP_SANDBOX";
pub(crate) const ENV_DISABLE_APP_SANDBOX: &str = "LASTDB_DISABLE_APP_SANDBOX";

/// Paths describing the boundary for one registry app invocation.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) struct SandboxSpec<'a> {
    pub(crate) home: &'a Path,
    pub(crate) socket: &'a Path,
    pub(crate) apps_root: &'a Path,
    pub(crate) app_data: &'a Path,
    pub(crate) extra_sockets: &'a [PathBuf],
    pub(crate) extra_writable_dirs: &'a [PathBuf],
    pub(crate) install_source: Option<&'a Path>,
    pub(crate) step_log: Option<&'a Path>,
}

/// True when `socket` resolves outside `home`.
pub(crate) fn is_external_socket(home: &Path, socket: &Path) -> bool {
    let home = canonical_path(home);
    let socket = canonical_path(socket);
    socket != home && !socket.starts_with(&home)
}

/// True when this process already runs inside an app sandbox or any macOS
/// Seatbelt profile, or when the escape hatch env var is set.
pub(crate) fn active_or_disabled() -> bool {
    env_flag(ENV_DISABLE_APP_SANDBOX) || env_flag(ENV_IN_APP_SANDBOX) || caller_is_sandboxed()
}

/// Build the child `Command`, wrapping it in macOS `sandbox-exec` when an
/// external per-app capability socket is used and no sandbox is already active.
/// Returns `(command, wrapped)`.
#[cfg(target_os = "macos")]
pub(crate) fn command(program: &OsStr, spec: &SandboxSpec<'_>) -> (Command, bool) {
    if active_or_disabled() || !is_external_socket(spec.home, spec.socket) {
        return (Command::new(program), false);
    }
    let home = canonical_path(spec.home);
    let app_data = canonical_path(spec.app_data);
    if app_data == home || app_data.starts_with(&home) {
        return (Command::new(program), false);
    }
    let rules = build_rules(spec, &home, &app_data);
    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.arg("-p").arg(rules.join("\n")).arg(program);
    (cmd, true)
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn command(program: &OsStr, _spec: &SandboxSpec<'_>) -> (Command, bool) {
    (Command::new(program), false)
}

#[cfg(target_os = "macos")]
fn build_rules(spec: &SandboxSpec<'_>, home: &Path, app_data: &Path) -> Vec<String> {
    let socket = canonical_path(spec.socket);
    let apps_root = canonical_path(spec.apps_root);
    let mut rules = vec!["(version 1)".to_owned(), "(allow default)".to_owned()];
    append_home_rules(&mut rules, home);
    append_socket_rules(&mut rules, spec, home, &socket, &apps_root);
    append_apps_rules(&mut rules, spec, home, &apps_root, app_data);
    rules
}

#[cfg(target_os = "macos")]
fn append_home_rules(rules: &mut Vec<String>, home: &Path) {
    rules.push(format!("(deny file-write* (subpath {}))", quote(home)));
    for file in ["identity.key", "app-grants.json"] {
        rules.push(format!(
            "(deny file-read* (literal {}))",
            quote(&home.join(file))
        ));
    }
    for dir in ["databases", "data", "cloud", "upgrade", "spool"] {
        rules.push(format!(
            "(deny file-read* (subpath {}))",
            quote(&home.join(dir))
        ));
    }
    let apps_sock = home.join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME);
    rules.push(format!(
        "(deny file-read* file-write* (literal {}))",
        quote(&apps_sock)
    ));
    rules.push(format!(
        "(deny network-outbound (remote unix-socket (path-literal {})))",
        quote(&apps_sock)
    ));
}

#[cfg(target_os = "macos")]
fn append_socket_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    socket: &Path,
    apps_root: &Path,
) {
    if let Some(socket_dir) = socket.parent().filter(|&dir| {
        dir != home
            && dir != apps_root
            && dir
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("lastdb-app-"))
    }) {
        rules.push(format!(
            "(deny file-read* file-write* (subpath {}))",
            quote(socket_dir)
        ));
        rules.push(format!(
            "(allow file-read-metadata (literal {}))",
            quote(socket_dir)
        ));
        rules.push(format!(
            "(allow file-read* file-write* (literal {}))",
            quote(socket)
        ));
        rules.push(format!(
            "(deny network-outbound (remote unix-socket (subpath {})))",
            quote(socket_dir)
        ));
        rules.push(format!(
            "(allow network-outbound (remote unix-socket (path-literal {})))",
            quote(socket)
        ));
    }
    for extra in spec.extra_sockets {
        let extra = canonical_path(extra);
        if extra == home || extra.starts_with(home) {
            continue;
        }
        rules.push(format!(
            "(allow file-read* file-write* (literal {}))",
            quote(&extra)
        ));
        rules.push(format!(
            "(allow network-outbound (remote unix-socket (path-literal {})))",
            quote(&extra)
        ));
    }
}

#[cfg(target_os = "macos")]
fn append_apps_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    apps_root: &Path,
    app_data: &Path,
) {
    rules.push(format!("(deny file-write* (subpath {}))", quote(apps_root)));
    rules.push(format!("(allow file-write* (subpath {}))", quote(app_data)));
    for dir in spec.extra_writable_dirs {
        let dir = canonical_path(dir);
        if dir != home && !dir.starts_with(home) {
            rules.push(format!("(allow file-write* (subpath {}))", quote(&dir)));
        }
    }
    if let Some(source) = spec.install_source {
        let source = canonical_path(source);
        rules.push(format!("(allow file-write* (subpath {}))", quote(&source)));
    }
    if let Some(log) = spec.step_log {
        let log = canonical_path(log);
        rules.push(format!("(allow file-write* (literal {}))", quote(&log)));
    }
}

fn env_flag(name: &str) -> bool {
    std::env::var_os(name).as_deref() == Some(OsStr::new("1"))
}

#[cfg(target_os = "macos")]
fn caller_is_sandboxed() -> bool {
    extern "C" {
        // From libSystem. With a null operation it reports whether the process
        // already runs inside a Seatbelt profile.
        fn sandbox_check(
            pid: libc::pid_t,
            operation: *const libc::c_char,
            kind: libc::c_int,
            ...
        ) -> libc::c_int;
    }
    // SAFETY: a null operation is the documented "is it sandboxed" query; the
    // call reads no memory of ours.
    unsafe { sandbox_check(libc::getpid(), std::ptr::null(), 0) != 0 }
}

#[cfg(not(target_os = "macos"))]
const fn caller_is_sandboxed() -> bool {
    false
}

fn canonical_path(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let Some(parent) = path.parent() else {
        return path.to_path_buf();
    };
    let Ok(real_parent) = std::fs::canonicalize(parent) else {
        return path.to_path_buf();
    };
    match path.file_name() {
        Some(name) => real_parent.join(name),
        None => real_parent,
    }
}

#[cfg(target_os = "macos")]
fn quote(path: &Path) -> String {
    let text = path.to_string_lossy();
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}
