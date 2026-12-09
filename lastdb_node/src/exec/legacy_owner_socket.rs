//! The owner socket under its old name, `folddb.sock`, for the one release after the rename
//! to `owner.sock`. Delete this file, with `LEGACY_OWNER_SOCKET_FILE_NAME` and the client
//! fallbacks, in the release after.

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use super::UdsServer;

/// Serve the owner socket under its old name, `folddb.sock`, for the one release after the
/// rename: an older `lastdb upgrade` probes the new daemon there, and older app builds that are
/// not launched with `LASTDB_SOCKET_PATH` connect there. The same server and worker pool answer
/// it. Only a daemon on the default socket path gets it. A bind or accept failure is logged
/// and only ends the old name.
pub fn serve_legacy_owner_socket(
    default_sock: bool,
    home: &Path,
    server: &UdsServer,
    stop: &Arc<AtomicBool>,
) -> Result<Option<std::thread::JoinHandle<()>>, String> {
    if !default_sock {
        return Ok(None);
    }
    let path = home.join(crate::lastdb_uds::LEGACY_OWNER_SOCKET_FILE_NAME);
    let socket = match crate::lastdb_uds::UdsSocket::bind_at(path.clone()) {
        Ok(socket) => socket,
        Err(error) => {
            tracing::warn!(path = %path.display(), error = %error, "legacy owner socket not bound");
            return Ok(None);
        }
    };
    let server = server.clone();
    let stop = Arc::clone(stop);
    std::thread::Builder::new()
        .name("lastdbd-legacy-owner-socket".into())
        .spawn(move || {
            if let Err(error) = server.serve(&socket, &stop) {
                tracing::warn!(error = %error, "legacy owner socket accept loop failed");
            }
            drop(socket);
        })
        .map(Some)
        .map_err(|e| format!("failed to start the legacy owner socket: {e}"))
}
