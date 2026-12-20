//! Per-connection helpers of the socket servers: the send buffer of an accepted stream, the
//! log line of a connection that ended with an error, and the memory permits a parsed
//! request keeps.

use std::io::Write;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

/// Unix microseconds let the isolated runner align socket intervals with the
/// client and physical log. Only emit the driver's numeric ID, never header text.
pub(super) struct SocketClock {
    id: u64,
    arrival: [u64; 5],
    deferred: Option<[u64; 2]>,
}

fn unix_us() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(elapsed.as_micros()).unwrap_or_default()
}

impl SocketClock {
    pub(super) fn accept(apps: bool) -> Option<u64> {
        static TIMING: OnceLock<bool> = OnceLock::new();
        let enabled = !apps
            && *TIMING.get_or_init(|| {
                std::env::var("LASTDB_COMMIT_TIMING").as_deref() == Ok("1")
                    && std::env::var("LASTDB_ISOLATED_COPY").as_deref() == Ok("1")
            });
        enabled.then(unix_us)
    }

    pub(super) fn worker(accepted: u64) -> [u64; 2] {
        [accepted, unix_us()]
    }

    pub(super) fn reserved([accepted, worker]: [u64; 2]) -> [u64; 3] {
        [accepted, worker, unix_us()]
    }

    pub(super) fn headers([accepted, worker, reserved]: [u64; 3]) -> [u64; 4] {
        [accepted, worker, reserved, unix_us()]
    }

    pub(super) fn parsed(
        [accepted, worker, reserved, headers]: [u64; 4],
        req: &UdsRequest,
    ) -> Option<Self> {
        let parsed = unix_us();
        Some(Self {
            id: req.header("x-request-id")?.parse().ok()?,
            arrival: [accepted, worker, reserved, headers, parsed],
            deferred: None,
        })
    }

    pub(super) fn dispatch(self) -> (Self, u64, Instant) {
        (self, unix_us(), Instant::now())
    }

    /// Retain the monotonic admission measurement. The two timestamps bound the
    /// same interval, from task dispatch before slot acquisition through routing.
    pub(super) fn routed(mut self, dispatch: u64, start: Instant, wait: Duration) -> Self {
        let routed = unix_us();
        let duration = start.elapsed();
        self.deferred = Some([dispatch, routed]);
        let _ = writeln!(
            std::io::stderr().lock(),
            "lastdb_commit event=admission start_us={dispatch} duration_ns={} task={} id={} permit_ns={}",
            duration.as_nanos(), tokio::task::id(), self.id, wait.as_nanos()
        );
        self
    }

    pub(super) fn finish(
        clock: Option<&Self>,
        send: impl FnOnce() -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let Some(clock) = clock else {
            return send();
        };
        let before = unix_us();
        let result = send();
        let finished = unix_us();
        let [accepted, worker, reserved, headers, parsed] = clock.arrival;
        let id = clock.id;
        let mut log = std::io::stderr().lock();
        if let Some([dispatch, routed]) = clock.deferred {
            // The deferred reply has just resumed on a socket worker.
            let _ = writeln!(
                log,
                "write_clock {id} {accepted} {worker} {reserved} {parsed} {dispatch} {routed} {before} {finished} {headers}"
            );
        } else {
            let _ = writeln!(
                log,
                "mixed_clock {id} {accepted} {worker} {reserved} {parsed} {before} {finished} {headers}"
            );
        }
        result
    }
}
