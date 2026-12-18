//! Anonymous counts belong to a persistent installation. Neither an explicit
//! data directory nor the absence of cloud credentials implies a temporary home.

use crate::profile::endpoints::Environment;
use std::path::{Path, PathBuf};

fn set(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty())
}

/// A command can address a session directly, outside the environment created
/// by the session driver. Its key is the first 16 hex digits of a project hash.
fn session_home(path: &Path) -> bool {
    if path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|name| name == ".lastdb-dev" || name.starts_with(".lastdb-dev-"))
    {
        return true;
    }
    let Some(key) = path.parent() else {
        return false;
    };
    key.parent()
        .is_some_and(|root| root.ends_with("lastdb/sessions"))
        && key
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .is_some_and(|s| s.len() == 16 && s.bytes().all(|c| c.is_ascii_hexdigit()))
}

fn system_temp(path: &Path) -> bool {
    // macOS exposes /tmp and /var through /private. A hook may also have
    // replaced TMPDIR with its own directory before launching the CLI.
    let path = path
        .strip_prefix("/private")
        .unwrap_or_else(|_| path.strip_prefix("/").unwrap_or(path));
    if ["tmp", "var/tmp", "dev/shm"]
        .iter()
        .any(|root| path.starts_with(root))
    {
        return true;
    }
    // Darwin's per-user temporary directory survives a change of TMPDIR.
    path.strip_prefix("var/folders")
        .is_ok_and(|rest| rest.iter().nth(2).is_some_and(|part| part == "T"))
}

fn below(path: &Path, root: &Path) -> bool {
    root.is_absolute() && root.parent().is_some() && path.starts_with(root)
}

fn temporary(path: &Path) -> bool {
    if system_temp(path) {
        return true;
    }
    let runner = std::env::var_os("RUNNER_TEMP").map(PathBuf::from);
    std::iter::once(std::env::temp_dir())
        .chain(runner)
        .any(|root| below(path, &root) || root.canonicalize().is_ok_and(|real| below(path, &real)))
}

/// Setup can run before the final directory exists. Resolve its existing
/// ancestors too, so a symlink to a scratch directory cannot hide the home.
fn physical_path(path: &Path) -> Option<PathBuf> {
    for parent in path.ancestors() {
        match parent.canonicalize() {
            Ok(real) => return Some(real.join(path.strip_prefix(parent).ok()?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    None
}

pub(super) fn hosted_job() -> bool {
    set("GITHUB_ACTIONS") && !super::send::local_capture()
}

pub(super) fn exclusion(home: &Path) -> Option<&'static str> {
    if super::send::disabled() {
        return Some("invalid_destination");
    }
    if set("LASTDB_DEV_ACTIVE") || set("LASTDB_DEV_LOCAL_RELAY") || set("LASTDB_DEV_LOCAL_MAILBOX")
    {
        return Some("dev_session");
    }
    let Ok(path) = std::path::absolute(home) else {
        return Some("unknown_home");
    };
    let Some(real) = physical_path(&path) else {
        return Some("unknown_home");
    };
    if session_home(&path) || session_home(&real) {
        return Some("dev_session");
    }
    // The packaged CLI operation captures real commands on loopback. It
    // cannot send to a cloud endpoint or attach an id to a checkout.
    if super::send::local_capture() {
        return None;
    }
    if set("LASTDB_ISOLATED_COPY") {
        return Some("isolated_copy");
    }
    let explicit = Environment::explicit_from_env();
    for key in ["LASTDB_ENV", "LASTDB_CLOUD_ENV"] {
        if let Some(value) = std::env::var_os(key) {
            let raw = value.to_str().unwrap_or("?").trim();
            if !raw.is_empty()
                && (explicit.is_none() || Environment::try_from_str(raw).ok() != explicit)
            {
                return Some("unknown_environment");
            }
        }
    }
    // An explicit DEV process can exercise DEV telemetry on an isolated home.
    // environment() rejects conflicting credentials or command hints.
    if explicit == Some(Environment::Dev) {
        return None;
    }
    if set("LASTDB_RELAY_URL") {
        return Some("relay_override");
    }
    if temporary(&path) || (path != real && temporary(&real)) {
        return Some("temporary_home");
    }
    if super::send::development_build() {
        return Some("dev_build");
    }
    None
}
