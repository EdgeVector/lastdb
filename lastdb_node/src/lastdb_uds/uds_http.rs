//! Minimal HTTP/1.1 framing and connection deadlines for the Unix-domain socket.

use std::io::{self, BufRead, IoSlice, Read, Write};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use fold_db::access::AccessContext;

pub const MAX_LINE_LEN: usize = 8 * 1024;
pub const MAX_HEADERS_TOTAL: usize = 64 * 1024;
pub const MAX_BODY_LEN: usize = 128 * 1024 * 1024;

/// How far `receive_connection` reads a body, and who answers when it is over.
#[derive(Clone, Copy)]
pub struct ReadPolicy {
    max_body: usize,
    drain_oversize: bool,
    defer_oversize: bool,
}

impl ReadPolicy {
    /// Owner socket. An oversize body is refused here, without reading it.
    #[must_use]
    pub const fn owner(max_body: usize) -> Self {
        Self {
            max_body,
            drain_oversize: false,
            defer_oversize: false,
        }
    }

    /// App socket. An oversize body is discarded and the caller writes the
    /// refusal, so the app API can use its own error shape.
    #[must_use]
    pub const fn app(max_body: usize) -> Self {
        Self {
            max_body,
            drain_oversize: true,
            defer_oversize: true,
        }
    }
}

const MAX_HEADER_COUNT: usize = 256;
const UDS_CONN_BUDGET: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdsRequest {
    pub method: String,
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl UdsRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find_map(|(n, v)| n.eq_ignore_ascii_case(name).then_some(v.as_str()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdsResponse {
    pub status: u16,
    pub reason: &'static str,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl UdsResponse {
    pub fn new(status: u16, reason: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason,
            headers: Vec::new(),
            body,
        }
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

enum HttpErr {
    Silent,
    Bad,
    Version,
    HeadersLarge,
    BodyLarge,
}

impl From<io::Error> for HttpErr {
    fn from(_: io::Error) -> Self {
        Self::Silent
    }
}

fn read_line<R: BufRead>(r: &mut R) -> Result<Option<Vec<u8>>, HttpErr> {
    let mut buf = Vec::new();
    if r.take((MAX_LINE_LEN as u64) + 2)
        .read_until(b'\n', &mut buf)?
        == 0
    {
        return Ok(None);
    }
    if buf.pop() != Some(b'\n') {
        return Err(if buf.len() > MAX_LINE_LEN {
            HttpErr::HeadersLarge
        } else {
            HttpErr::Bad
        });
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    if buf.len() > MAX_LINE_LEN {
        Err(HttpErr::HeadersLarge)
    } else {
        Ok(Some(buf))
    }
}

enum ReadKind {
    Ready(UdsRequest),
    Oversize(UdsRequest),
}

fn read_request<R: BufRead>(mut reader: R, policy: &ReadPolicy) -> Result<ReadKind, HttpErr> {
    let line = read_line(&mut reader)?.ok_or(HttpErr::Silent)?;
    let s = std::str::from_utf8(&line).map_err(|_| HttpErr::Bad)?;
    let [method, target, version] = s.split(' ').collect::<Vec<_>>()[..] else {
        return Err(HttpErr::Bad);
    };
    if method.is_empty() || !method.bytes().all(|b| b.is_ascii_graphic()) || target.is_empty() {
        return Err(HttpErr::Bad);
    }
    if version != "HTTP/1.0" && version != "HTTP/1.1" {
        return Err(HttpErr::Version);
    }
    let (method, target) = (method.to_string(), target.to_string());
    let (mut headers, mut total) = (Vec::new(), 0usize);
    loop {
        let l = read_line(&mut reader)?.ok_or(HttpErr::Bad)?;
        if l.is_empty() {
            break;
        }
        total = total.saturating_add(l.len());
        if total > MAX_HEADERS_TOTAL || headers.len() >= MAX_HEADER_COUNT {
            return Err(HttpErr::HeadersLarge);
        }
        let (raw, val) = std::str::from_utf8(&l)
            .ok()
            .and_then(|s| s.split_once(':'))
            .ok_or(HttpErr::Bad)?;
        let n = raw.trim();
        if n.is_empty() || n.bytes().any(|b| b == b' ' || b == b'\t') {
            return Err(HttpErr::Bad);
        }
        headers.push((n.to_string(), val.trim().to_string()));
    }
    if headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("transfer-encoding"))
    {
        return Err(HttpErr::Bad);
    }
    match read_body(&mut reader, &headers, policy) {
        Ok(body) => Ok(ReadKind::Ready(UdsRequest {
            method,
            target,
            headers,
            body,
        })),
        Err(HttpErr::BodyLarge) => Ok(ReadKind::Oversize(UdsRequest {
            method,
            target,
            headers,
            body: Vec::new(),
        })),
        Err(err) => Err(err),
    }
}

fn discard_exact(r: &mut impl Read, mut left: usize) -> Result<(), HttpErr> {
    let mut buf = [0u8; 8192];
    while left > 0 {
        let nread = left.min(buf.len());
        let n = r.read(&mut buf[..nread])?;
        if n == 0 {
            return Err(HttpErr::Bad);
        }
        left -= n;
    }
    Ok(())
}

/// Upper bound on discarding an oversize app-socket body so small overflows still get a clean
/// JSON 413 reply without allowing multi-gigabyte `Content-Length` headers to pin worker threads.
const MAX_OVERSIZE_DRAIN_BYTES: usize = 16 * 1024 * 1024;

fn read_body(
    r: &mut impl Read,
    headers: &[(String, String)],
    policy: &ReadPolicy,
) -> Result<Vec<u8>, HttpErr> {
    let max = policy.max_body as u64;
    let (mut len, mut seen) = (0usize, false);
    for (n, v) in headers {
        if n.eq_ignore_ascii_case("content-length") {
            let p: usize = v.trim().parse().map_err(|_| HttpErr::Bad)?;
            if seen && p != len {
                return Err(HttpErr::Bad);
            }
            (len, seen) = (p, true);
        }
    }
    if len as u64 > max {
        if policy.drain_oversize && len <= MAX_OVERSIZE_DRAIN_BYTES {
            discard_exact(r, len)?;
        }
        return Err(HttpErr::BodyLarge);
    }
    let mut body = Vec::new();
    body.try_reserve_exact(len).map_err(|_| HttpErr::Silent)?;
    body.resize(len, 0);
    r.read_exact(&mut body).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            HttpErr::Bad
        } else {
            HttpErr::Silent
        }
    })?;
    Ok(body)
}

/// The owner socket's refusal of a connection that its full worker queue turned away.
pub(super) const OWNER_QUEUE_FULL_BODY: &[u8] = br#"{"error":{"code":"uds_worker_queue_full","message":"the owner socket is busy","detail":{"status":"busy","error":"uds_worker_queue_full"}}}"#;
/// The app socket's full queue: a whole-request `busy`. Kept with `Retry-After: 1`.
pub(super) const APP_QUEUE_FULL_BODY: &[u8] =
    br#"{"error":{"code":"busy","message":"the app socket is busy"}}"#;

/// The reason phrase of an HTTP status this node answers with.
#[must_use]
pub const fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        423 => "Locked",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        507 => "Insufficient Storage",
        _ => "Internal Server Error",
    }
}

/// A refusal at `status` with the one error envelope as its body.
#[must_use]
pub fn envelope_response(status: u16, error: lastdb_api::Error) -> UdsResponse {
    let body = serde_json::to_vec(&lastdb_api::ErrorEnvelope::from(error)).unwrap_or_else(|_| {
        br#"{"error":{"code":"internal","message":"internal error"}}"#.to_vec()
    });
    UdsResponse::new(status, reason_phrase(status), body)
        .with_header("Content-Type", "application/json")
}

pub(super) fn write_busy_and_close(stream: &mut UnixStream, body: &[u8]) -> io::Result<()> {
    let resp = UdsResponse::new(503, "Service Unavailable", body.to_vec())
        .with_header("Content-Type", "application/json")
        .with_header("Retry-After", "1");
    write_with_budget(stream, &resp, Duration::from_secs(2))
}

struct DeadlineStream<'a>(&'a UnixStream, Instant);

impl DeadlineStream<'_> {
    fn arm(&self, set: impl Fn(Option<Duration>) -> io::Result<()>) -> io::Result<()> {
        let rem = self.1.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "uds: aggregate per-connection deadline exhausted",
            ));
        }
        set(Some(rem))
    }
}

impl Read for DeadlineStream<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.arm(|d| self.0.set_read_timeout(d))?;
        self.0.read(buf)
    }
}

impl Write for DeadlineStream<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.arm(|d| self.0.set_write_timeout(d))?;
        self.0.write(buf)
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.arm(|d| self.0.set_write_timeout(d))?;
        self.0.write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn write_with_budget(
    stream: &mut UnixStream,
    resp: &UdsResponse,
    budget: Duration,
) -> io::Result<()> {
    let mut head: Vec<u8> = Vec::with_capacity(256);
    write!(
        head,
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.reason,
        resp.body.len()
    )?;
    for (n, v) in &resp.headers {
        if !n.eq_ignore_ascii_case("content-length") && !n.eq_ignore_ascii_case("connection") {
            write!(head, "{n}: {v}\r\n")?;
        }
    }
    head.extend_from_slice(b"\r\n");
    let mut w = DeadlineStream(stream, Instant::now() + budget);
    write_head_and_body(&mut w, &head, &resp.body)?;
    w.flush()?;
    let _ = stream.shutdown(std::net::Shutdown::Write);
    Ok(())
}

/// The head and the body in one `writev` when the socket buffer takes them,
/// rather than one write for each header line and then the body.
fn write_head_and_body(w: &mut impl Write, head: &[u8], body: &[u8]) -> io::Result<()> {
    let (mut head, mut body) = (head, body);
    while !head.is_empty() {
        let n = match w.write_vectored(&[IoSlice::new(head), IoSlice::new(body)]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if n < head.len() {
            head = &head[n..];
        } else {
            body = &body[n - head.len()..];
            head = &[];
        }
    }
    w.write_all(body)
}

pub enum Received {
    Ready(UdsRequest, AccessContext),
    Finished,
    BodyTooLarge(UdsRequest),
}

fn http_refusal(err: &HttpErr) -> Option<(u16, lastdb_api::ErrorCode, &'static str)> {
    use lastdb_api::ErrorCode;
    match err {
        HttpErr::Silent => None,
        HttpErr::Bad => Some((400, ErrorCode::InvalidRequest, "malformed HTTP request")),
        HttpErr::Version => Some((
            505,
            ErrorCode::InvalidRequest,
            "only HTTP/1.0 and HTTP/1.1 are served",
        )),
        HttpErr::HeadersLarge => Some((431, ErrorCode::TooLarge, "request headers are too large")),
        HttpErr::BodyLarge => Some((413, ErrorCode::TooLarge, "request body is too large")),
    }
}

fn refuse_http(stream: &mut UnixStream, err: &HttpErr) -> io::Result<Received> {
    let Some((status, code, message)) = http_refusal(err) else {
        return Ok(Received::Finished);
    };
    let response = envelope_response(status, lastdb_api::Error::new(code, message));
    finish_connection(stream, &response)?;
    Ok(Received::Finished)
}

pub fn receive_connection(
    stream: &mut UnixStream,
    owner: &str,
    policy: &ReadPolicy,
) -> io::Result<Received> {
    let r = stream.try_clone()?;
    match read_request(
        io::BufReader::new(DeadlineStream(&r, Instant::now() + UDS_CONN_BUDGET)),
        policy,
    ) {
        Ok(ReadKind::Ready(req)) => Ok(Received::Ready(req, AccessContext::owner(owner))),
        Ok(ReadKind::Oversize(req)) if policy.defer_oversize => Ok(Received::BodyTooLarge(req)),
        Ok(ReadKind::Oversize(_)) => refuse_http(stream, &HttpErr::BodyLarge),
        Err(err) => refuse_http(stream, &err),
    }
}

pub fn finish_connection(stream: &mut UnixStream, response: &UdsResponse) -> io::Result<()> {
    write_with_budget(stream, response, UDS_CONN_BUDGET)
}
