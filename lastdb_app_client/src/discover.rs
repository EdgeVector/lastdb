//! Where the node's socket is: the rule of `@lastdb/app-sdk` (`openDiscoveredSocket`).

use std::env;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

const SOCKET_FILE_NAME: &str = "folddb.sock";

/// `LASTDB_SOCKET_PATH` (the launcher sets it to the app socket), then `FOLDDB_SOCKET_PATH`,
/// then `<LASTDB_HOME or ~/.lastdb>/folddb.sock`. A path never comes from a constant under `data/`.
///
/// # Errors
/// [`Error::NoSocket`] when no variable names a socket and `HOME` is not set.
pub fn socket_path() -> Result<PathBuf> {
    for name in ["LASTDB_SOCKET_PATH", "FOLDDB_SOCKET_PATH"] {
        if let Some(path) = variable(name) {
            return Ok(expand_tilde(&path));
        }
    }
    let home = match variable("LASTDB_HOME") {
        Some(home) => expand_tilde(&home),
        None => user_home()
            .ok_or_else(|| {
                Error::NoSocket(
                    "set LASTDB_SOCKET_PATH: neither LASTDB_HOME nor HOME is set".into(),
                )
            })?
            .join(".lastdb"),
    };
    Ok(home.join(SOCKET_FILE_NAME))
}

/// True for the shared app socket (`apps.sock`) or a database-bound app socket
/// (`.../lastdb-app-<id>/<N>` or `.../lastdb-launched-<id>/<N>`), resolving symlinks first.
pub(crate) fn is_app_socket_path(socket: &Path) -> bool {
    let resolved = std::fs::canonicalize(socket).unwrap_or_else(|_| socket.to_path_buf());
    let Some(name) = resolved.file_name().and_then(OsStr::to_str) else {
        return false;
    };
    if name == "apps.sock" {
        return true;
    }
    let parent_is_bound = resolved
        .parent()
        .and_then(Path::file_name)
        .and_then(OsStr::to_str)
        .is_some_and(|dir| dir.starts_with("lastdb-app-") || dir.starts_with("lastdb-launched-"));
    parent_is_bound && !name.is_empty() && name.as_bytes().iter().all(u8::is_ascii_digit)
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn user_home() -> Option<PathBuf> {
    variable("HOME").map(PathBuf::from)
}

fn expand_tilde(path: &str) -> PathBuf {
    if path == "~" {
        return user_home().unwrap_or_else(|| PathBuf::from(path));
    }
    match (path.strip_prefix("~/"), user_home()) {
        (Some(rest), Some(home)) => home.join(rest),
        _ => PathBuf::from(path),
    }
}
