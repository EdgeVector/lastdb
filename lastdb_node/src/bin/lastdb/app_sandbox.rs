//! Minimal deny-only macOS Seatbelt boundary for registry-installed apps.
//!
//! Launches and restricted install steps keep `(allow default)` so compilers,
//! runtimes, network access, `/tmp`, and user workspace files work normally.
//! All `<home>` (and `~/.lastdb`) state and sockets are denied by default except
//! `<home>` directory metadata and `<home>/current` -> `<home>/programs/...` so
//! the `lastdb` CLI binary can execute. Other apps' `/tmp/lastdb-app-*` sockets,
//! `<apps_root>/private-lists.json`, sibling `<apps_root>/<other>/data`, writes
//! to `<apps_root>` outside approved writable directories, and user persistence
//! locations (`LaunchAgents`, `Application Support`, `~/.local/bin`, registry
//! cache, `~/.config/lastdb`) are denied.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) const ENV_IN_APP_SANDBOX: &str = "LASTDB_IN_APP_SANDBOX";
pub(crate) const ENV_DISABLE_APP_SANDBOX: &str = "LASTDB_DISABLE_APP_SANDBOX";

/// Paths describing the boundary for one registry app invocation.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) struct SandboxSpec<'a> {
    pub(crate) home: &'a Path,
    pub(crate) socket: Option<&'a Path>,
    pub(crate) apps_root: &'a Path,
    pub(crate) app_data: &'a Path,
    pub(crate) extra_sockets: &'a [PathBuf],
    pub(crate) extra_writable_dirs: &'a [PathBuf],
    pub(crate) install_source: Option<&'a Path>,
    pub(crate) step_log: Option<&'a Path>,
}

/// True when `socket` resolves outside `home` (and outside `~/.lastdb` if different).
pub(crate) fn is_external_socket(home: &Path, socket: &Path) -> bool {
    let home = canonical_path(home);
    let socket = canonical_path(socket);
    if socket == home || socket.starts_with(&home) {
        return false;
    }
    if let Some(default_home) = default_user_lastdb_home() {
        if socket == default_home || socket.starts_with(&default_home) {
            return false;
        }
    }
    true
}

/// True when this process already runs inside an active macOS Seatbelt profile
/// (verified via kernel `sandbox_check`), or when the explicit owner escape
/// hatch env var is set. Never trusts spoofable `LASTDB_IN_APP_SANDBOX`.
pub(crate) fn active_or_disabled() -> bool {
    env_flag(ENV_DISABLE_APP_SANDBOX) || caller_is_sandboxed()
}

fn default_user_lastdb_home() -> Option<PathBuf> {
    let user_home = std::env::var_os("HOME").filter(|v| !v.is_empty())?;
    Some(canonical_path(&PathBuf::from(user_home).join(".lastdb")))
}

fn validate_outside_homes(home: &Path, app_data: &Path) -> Result<(), String> {
    if app_data == home || app_data.starts_with(home) {
        return Err(format!(
            "the app data folder must stay outside the LastDB home: {}",
            app_data.display()
        ));
    }
    if let Some(default_home) = default_user_lastdb_home() {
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
/// Seatbelt is already active in this process or explicitly disabled.
#[cfg(target_os = "macos")]
pub(crate) fn command(program: &OsStr, spec: &SandboxSpec<'_>) -> Result<(Command, bool), String> {
    let home = canonical_path(spec.home);
    let app_data = canonical_path(spec.app_data);
    validate_outside_homes(&home, &app_data)?;
    if active_or_disabled() {
        return Ok((Command::new(program), false));
    }
    let rules = build_rules(spec, &home, &app_data);
    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.arg("-p").arg(rules.join("\n")).arg(program);
    Ok((cmd, true))
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn command(program: &OsStr, spec: &SandboxSpec<'_>) -> Result<(Command, bool), String> {
    let home = canonical_path(spec.home);
    let app_data = canonical_path(spec.app_data);
    validate_outside_homes(&home, &app_data)?;
    Ok((Command::new(program), false))
}

#[cfg(target_os = "macos")]
fn build_rules(spec: &SandboxSpec<'_>, home: &Path, app_data: &Path) -> Vec<String> {
    let apps_root = canonical_path(spec.apps_root);
    let socket = spec
        .socket
        .map(canonical_path)
        .filter(|sock| is_external_socket(home, sock));
    let mut rules = vec!["(version 1)".to_owned(), "(allow default)".to_owned()];
    append_home_rules(&mut rules, home, &apps_root);
    append_persistence_rules(&mut rules);
    append_socket_rules(&mut rules, spec, home, socket.as_deref(), &apps_root);
    append_apps_rules(&mut rules, spec, home, &apps_root, app_data);
    rules
}

#[cfg(target_os = "macos")]
fn append_home_rules(rules: &mut Vec<String>, home: &Path, apps_root: &Path) {
    append_single_home_rules(rules, home);
    if let Some(default_home) = default_user_lastdb_home() {
        if default_home != home && !apps_root.starts_with(&default_home) {
            append_single_home_rules(rules, &default_home);
        }
    }
}

#[cfg(target_os = "macos")]
fn append_single_home_rules(rules: &mut Vec<String>, home: &Path) {
    rules.push(format!(
        "(deny file-read* file-write* (subpath {}))",
        quote(home)
    ));
    rules.push(format!(
        "(deny network-outbound (remote unix-socket (subpath {})))",
        quote(home)
    ));
    rules.push(format!(
        "(allow file-read-metadata (literal {}))",
        quote(home)
    ));
    rules.push(format!(
        "(allow file-read* (literal {}))",
        quote(&home.join("current"))
    ));
    rules.push(format!(
        "(allow file-read* (subpath {}))",
        quote(&home.join("programs"))
    ));
}

#[cfg(target_os = "macos")]
fn append_persistence_rules(rules: &mut Vec<String>) {
    let mut protected = Vec::new();
    if let Some(raw_home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        let user_home = canonical_path(Path::new(&raw_home));
        protected.push(user_home.join("Library/LaunchAgents"));
        protected.push(user_home.join("Library/Application Support"));
        protected.push(user_home.join(".local/bin"));
        protected.push(
            user_home
                .join(".local/state")
                .join(disk_format::layout::APP_REGISTRY_CACHE_DIR),
        );
        protected.push(user_home.join(".config/lastdb"));
    }
    if let Some(xdg_cfg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        protected.push(canonical_path(&PathBuf::from(xdg_cfg).join("lastdb")));
    }
    if let Some(xdg_state) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        protected.push(canonical_path(
            &PathBuf::from(xdg_state).join(disk_format::layout::APP_REGISTRY_CACHE_DIR),
        ));
    }
    for path in protected {
        let resolved = canonical_path(&path);
        rules.push(format!("(deny file-write* (subpath {}))", quote(&resolved)));
    }
}

#[cfg(target_os = "macos")]
fn append_socket_rules(
    rules: &mut Vec<String>,
    spec: &SandboxSpec<'_>,
    home: &Path,
    socket: Option<&Path>,
    apps_root: &Path,
) {
    rules
        .push("(deny file-read* file-write* (regex #\"^(/private)?/tmp/lastdb-app-\"))".to_owned());
    rules.push(
        "(deny network-outbound (remote unix-socket (regex #\"^(/private)?/tmp/lastdb-app-\")))"
            .to_owned(),
    );
    if let Some(socket) = socket {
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
                "(deny network-outbound (remote unix-socket (subpath {})))",
                quote(socket_dir)
            ));
            rules.push(format!(
                "(allow file-read-metadata (literal {}))",
                quote(socket_dir)
            ));
        }
        rules.push(format!(
            "(allow file-read* file-write* (literal {}))",
            quote(socket)
        ));
        rules.push(format!(
            "(allow network-outbound (remote unix-socket (path-literal {})))",
            quote(socket)
        ));
    }
    for extra in spec.extra_sockets {
        let extra = canonical_path(extra);
        if !is_external_socket(home, &extra) {
            continue;
        }
        if let Some(extra_dir) = extra
            .parent()
            .filter(|&dir| dir != home && dir != apps_root)
        {
            rules.push(format!(
                "(allow file-read-metadata (literal {}))",
                quote(extra_dir)
            ));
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
    for private_file in [
        disk_format::layout::PRIVATE_LISTS_FILE,
        disk_format::layout::PRIVATE_LISTS_LOCK_FILE,
    ] {
        rules.push(format!(
            "(deny file-read* file-write* (literal {}))",
            quote(&apps_root.join(private_file))
        ));
    }
    let escaped_root = regex_escape_path(apps_root);
    rules.push(format!(
        "(deny file-read* (regex #\"^{escaped_root}/[^/]+/data(/|$)\"))"
    ));
    rules.push(format!(
        "(allow file-read* file-write* (subpath {}))",
        quote(app_data)
    ));
    for dir in spec.extra_writable_dirs {
        let dir = canonical_path(dir);
        if is_external_socket(home, &dir) {
            rules.push(format!(
                "(allow file-read* file-write* (subpath {}))",
                quote(&dir)
            ));
        }
    }
    if let Some(source) = spec.install_source {
        let source = canonical_path(source);
        if is_external_socket(home, &source) {
            rules.push(format!("(allow file-write* (subpath {}))", quote(&source)));
        }
    }
    if let Some(log) = spec.step_log {
        let log = canonical_path(log);
        if is_external_socket(home, &log) {
            rules.push(format!("(allow file-write* (literal {}))", quote(&log)));
        }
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
    let mut missing = Vec::new();
    let mut cur = path;
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            missing.push(name);
        }
        if let Ok(mut real) = std::fs::canonicalize(parent) {
            for comp in missing.into_iter().rev() {
                real.push(comp);
            }
            return real;
        }
        cur = parent;
    }
    path.to_path_buf()
}

#[cfg(target_os = "macos")]
fn quote(path: &Path) -> String {
    let text = path.to_string_lossy();
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

#[cfg(target_os = "macos")]
fn regex_escape_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let mut out = String::with_capacity(text.len() + 8);
    for ch in text.chars() {
        if matches!(
            ch,
            '\\' | '.'
                | '+'
                | '*'
                | '?'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '^'
                | '$'
                | '|'
                | '"'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
