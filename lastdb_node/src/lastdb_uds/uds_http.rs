//! Minimal HTTP/1.1 framing and connection deadlines for the Unix-domain socket.

use std::io::{self, BufRead, Read};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use fold_db::access::AccessContext;

mod write;
use write::{write_with_budget, DeadlineStream};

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
    /// Local time to encode a read reply. Never included in the wire response.
    pub(crate) read_encode: Duration,
}

impl UdsResponse {
    pub(crate) fn time_read_encoding(encode: impl FnOnce() -> Self) -> Self {
        let started = Instant::now();
        let mut response = encode();
        response.read_encode = started.elapsed();
        response
    }

    pub fn new(status: u16, reason: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason,
            headers: Vec::new(),
            body,
            read_encode: Duration::ZERO,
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

fn read_request<R: BufRead>(
    mut reader: R,
    policy: &ReadPolicy,
    headers_received: impl FnOnce(),
) -> Result<ReadKind, HttpErr> {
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
    // The read buffer can already hold some or all of the body here.
    headers_received();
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

/// A full worker queue, on either socket: a whole-request `busy`, sent with `Retry-After: 1`.
pub(super) const QUEUE_FULL_BODY: &[u8] =
    br#"{"kind":"error","error":{"code":"busy","message":"the socket is busy","retryable":true,"retry_after_ms":1000}}"#;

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
        409 => "Conflict",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        423 => "Locked",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        507 => "Insufficient Storage",
        _ => "Internal Server Error",
    }
}

/// A refusal at `status` with the one error envelope as its body.
#[must_use]
pub fn envelope_response(status: u16, error: lastdb_api::Error) -> UdsResponse {
    let body = serde_json::to_vec(&lastdb_api::ErrorEnvelope::from(error)).unwrap_or_else(|_| {
        br#"{"kind":"error","error":{"code":"internal","message":"internal error","retryable":false}}"#.to_vec()
    });
    UdsResponse::new(status, reason_phrase(status), body)
        .with_header("Content-Type", "application/json")
}

pub(super) fn write_busy_and_close(stream: &mut UnixStream, body: &[u8]) -> io::Result<()> {
    let resp = UdsResponse::new(503, "Service Unavailable", body.to_vec())
        .with_header("Content-Type", "application/json")
        .with_header(lastdb_api::limits::headers::RETRY_AFTER, "1");
    write_with_budget(stream, &resp, Duration::from_secs(2))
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
            400,
            ErrorCode::InvalidRequest,
            "only HTTP/1.0 and HTTP/1.1 are served",
        )),
        HttpErr::HeadersLarge => Some((413, ErrorCode::TooLarge, "request headers are too large")),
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
    headers_received: impl FnOnce(),
) -> io::Result<Received> {
    let r = stream.try_clone()?;
    match read_request(
        io::BufReader::new(DeadlineStream(&r, Instant::now() + UDS_CONN_BUDGET)),
        policy,
        headers_received,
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
