//! Where the node's socket is: the rule of `@lastdb/app-sdk` (`openDiscoveredSocket`).

use std::env;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

const SOCKET_FILE_NAME: &str = "owner.sock";
/// The owner socket's name before the rename; used only when `owner.sock` is absent.
const LEGACY_SOCKET_FILE_NAME: &str = "folddb.sock";

/// `LASTDB_SOCKET_PATH` (the launcher sets it to the app socket), then `FOLDDB_SOCKET_PATH`,
/// then `<LASTDB_HOME or ~/.lastdb>/owner.sock` (or `folddb.sock` when only that one exists).
/// A path never comes from a constant under `data/`.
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
    let path = home.join(SOCKET_FILE_NAME);
    let legacy = home.join(LEGACY_SOCKET_FILE_NAME);
    Ok(if !path.exists() && legacy.exists() {
        legacy
    } else {
        path
    })
}

/// True for the shared app socket (`apps.sock`), resolving symlinks first.
///
/// Bound per-app capability sockets (`.../lastdb-app-<id>/<N>` or `.../lastdb-launched-<id>/<N>`)
/// already carry their app grant on the listener and accept requests without `X-LastDB-App`.
pub(crate) fn is_shared_app_socket_path(socket: &Path) -> bool {
    let resolved = std::fs::canonicalize(socket).unwrap_or_else(|_| socket.to_path_buf());
    resolved.file_name().and_then(OsStr::to_str) == Some("apps.sock")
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
