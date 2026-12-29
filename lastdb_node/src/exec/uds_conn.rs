//! Per-connection helpers of the socket servers: the send buffer of an accepted stream, the
//! log line of a connection that ended with an error, and the memory permits a parsed
//! request keeps.

use std::io::Write;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::OwnedSemaphorePermit;

use crate::host::ops;
use crate::lastdb_uds::uds_http::{self, UdsRequest, UdsResponse};

pub(super) const fn parse_budget(max_body: usize) -> usize {
    max_body + 4 * uds_http::MAX_HEADERS_TOTAL + 4 * uds_http::MAX_LINE_LEN
}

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

/// A request starts after worker admission and memory reservation. A read stays
/// on this worker through the socket write, including its synchronous block_on.
/// The CPU clock excludes waits and work delegated to other threads.
#[derive(Clone, Copy)]
pub(super) struct RequestClock {
    pub(super) start: Instant,
    receive: Duration,
    cpu: Option<u64>,
}

impl RequestClock {
    pub(super) fn start() -> Self {
        Self {
            start: Instant::now(),
            receive: Duration::ZERO,
            cpu: worker_cpu_ns(),
        }
    }

    pub(super) fn received(&mut self) {
        self.receive = self.start.elapsed();
    }

    pub(super) fn finish<'a>(
        self,
        stream: &mut UnixStream,
        req: &'a UdsRequest,
        call: ops::CallLabel,
        response: &UdsResponse,
        apps: bool,
    ) -> (ops::Completed<'a>, std::io::Result<()>) {
        let before_send = self.start.elapsed();
        let wrote = uds_http::finish_connection(stream, response);
        let elapsed = self.start.elapsed();
        let read = call
            .is_read()
            .then(|| self.read_timing(response, before_send, elapsed, wrote.is_err()));
        let done = ops::Completed {
            apps,
            headers: &req.headers,
            body: &req.body,
            call,
            status: response.status,
            elapsed,
            read,
        };
        (done, wrote)
    }

    fn read_timing(
        &self,
        response: &UdsResponse,
        before_send: Duration,
        elapsed: Duration,
        failed: bool,
    ) -> lastdb_api::OpsReadTiming {
        let cpu = self
            .cpu
            .and_then(|start| worker_cpu_ns()?.checked_sub(start));
        let handler = before_send.saturating_sub(self.receive);
        let encode = response.read_encode.min(handler);
        let ns = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        lastdb_api::OpsReadTiming {
            reads: 1,
            receive_ns: ns(self.receive),
            execute_ns: ns(handler - encode),
            encode_ns: ns(encode),
            send_ns: ns(elapsed.saturating_sub(before_send)),
            worker_cpu_ns: cpu.unwrap_or_default(),
            cpu_samples: u64::from(cpu.is_some()),
            response_bytes: response.body.len() as u64,
            send_errors: u64::from(failed),
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn worker_cpu_ns() -> Option<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is writable and the clock identifies the current thread.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } != 0 {
        return None;
    }
    u64::try_from(ts.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(ts.tv_nsec).ok()?)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn worker_cpu_ns() -> Option<u64> {
    None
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
