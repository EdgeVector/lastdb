//! Per-connection helpers of the socket servers: the send buffer of an accepted stream, the
//! log line of a connection that ended with an error, and the memory permits a parsed
//! request keeps.

use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;

use tokio::sync::OwnedSemaphorePermit;

use crate::lastdb_uds::uds_http::UdsRequest;

/// The send buffer of one accepted connection. The macOS default for a Unix
/// stream socket is 8 KiB (`net.local.stream.sendspace`), so a 1 MiB `/app/v6/read`
/// reply crossed it in more than a hundred blocking steps. The writer's send
/// buffer is the one that bounds a Unix stream on macOS and on Linux; the
/// reader's receive buffer does not, so only this side is set. macOS refuses a
/// size over `kern.ipc.maxsockbuf` (8 MiB by default); Linux caps it at
/// `net.core.wmem_max`. A refusal leaves the default and costs nothing else.
const SEND_BUFFER_BYTES: libc::c_int = 1 << 20;

pub(super) fn set_send_buffer(stream: &UnixStream) {
    let bytes = SEND_BUFFER_BYTES;
    // SAFETY: the descriptor stays open while `stream` is borrowed, and the
    // option value points at a live `c_int` of the length passed.
    let rc = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&raw const bytes).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        tracing::debug!(error = %std::io::Error::last_os_error(), "socket send buffer left at its default");
    }
}

pub(super) fn log_io(res: &std::io::Result<()>) {
    if let Err(e) = res {
        tracing::debug!(error = %e, "socket connection ended with error");
    }
}

pub(super) fn retain_permits(lease: &mut OwnedSemaphorePermit, req: &UdsRequest) -> bool {
    let hdr_vec = req.headers.capacity() * std::mem::size_of::<(String, String)>();
    let base = std::mem::size_of::<UdsRequest>()
        + req.body.capacity()
        + req.method.capacity()
        + req.target.capacity()
        + hdr_vec;
    let bytes = req
        .headers
        .iter()
        .fold(base, |t, (k, v)| t + k.capacity() + v.capacity());
    if bytes > lease.num_permits() {
        return false;
    }
    drop(lease.split(lease.num_permits() - bytes));
    true
}

pub(super) mod clocks {
    //! Temporary timestamps for numbered requests on the isolated diagnostic runner.
    use super::UdsRequest;
    use std::time::{SystemTime, UNIX_EPOCH};

    pub(in super::super) fn now() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros()
    }

    pub(in super::super) fn record(
        req: &UdsRequest,
        [accept, worker]: [u128; 2],
        reserved: u128,
        parsed: u128,
        routed: u128,
    ) {
        let finished = now();
        if let Some((id, _)) = diagnostic_start(req) {
            eprintln!("mixed_clock {id} {accept} {worker} {reserved} {parsed} {routed} {finished}");
        }
    }

    use std::sync::OnceLock;
    use std::time::Instant;
    // The isolated diagnostic driver numbers its requests. Never emit a header string.
    pub(in super::super) fn diagnostic_start(req: &UdsRequest) -> Option<(u64, Instant)> {
        static TIMING: OnceLock<bool> = OnceLock::new();
        if !*TIMING.get_or_init(|| {
            std::env::var("LASTDB_COMMIT_TIMING").as_deref() == Ok("1")
                && std::env::var("LASTDB_ISOLATED_COPY").as_deref() == Ok("1")
        }) {
            return None;
        }
        Some((req.header("x-request-id")?.parse().ok()?, Instant::now()))
    }
}
