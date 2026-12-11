//! The typed client of the `lastdb` CLI.
//!
//! Every call names one contract route (`lastdb_api::route::*Route`), sends that route's
//! request type and returns that route's reply type. A non-2xx status is the contract
//! `ErrorEnvelope`; its `Error` is the `Err` value. A socket failure is an `Error` too:
//! `busy` for a client timeout, `internal` for anything else.

use lastdb_api::limits::headers::X_LASTDB_CLIENT;
use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::read::{ReadItem, ReadRequest, ReadResult};
use lastdb_api::route::{HealthRoute, ReadRoute, VersionRoute};
use lastdb_api::{Body, Error, ErrorCode, ErrorEnvelope, Method, NoRequest, Route};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// One Unix socket of a node, with the deadline, extra headers and path parameters of the
/// calls made through it.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    socket: PathBuf,
    timeout: Duration,
    headers: Vec<(&'static str, String)>,
    params: Vec<(&'static str, String)>,
}

impl Client {
    /// The owner socket (`owner.sock`) of the node in `home`.
    pub(crate) fn owner(home: &Path) -> Self {
        Self::at(home.join(OWNER_SOCKET_FILE_NAME))
    }

    /// The socket at `socket`.
    pub(crate) fn at(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
            timeout: lastdb_node::lastdb_uds::admin_handler_timeout(),
            headers: Vec::new(),
            params: Vec::new(),
        }
    }

    pub(crate) fn socket(&self) -> &Path {
        &self.socket
    }

    /// The client deadline of each call. Defaults to the admin handler timeout.
    #[must_use]
    pub(crate) fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// One more request header, for example `X-LastDB-App`, `Idempotency-Key` or
    /// `X-LastDB-Consumer-Pid` (names in `lastdb_api::limits::headers`).
    #[must_use]
    pub(crate) fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    /// The value of the path parameter `{name}` of the route, for example `database`.
    #[must_use]
    pub(crate) fn param(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.params.push((name, value.into()));
        self
    }

    /// Whether a process accepts connections on the socket.
    pub(crate) fn reachable(&self) -> bool {
        UnixStream::connect(&self.socket).is_ok()
    }

    /// Call route `R` with `request`.
    pub(crate) fn call<R>(&self, request: &R::Request) -> Result<R::Reply, Error>
    where
        R: Route,
        R::Request: Serialize,
        R::Reply: DeserializeOwned,
    {
        match R::INFO.body {
            Body::Json | Body::OptionalJson => {
                let body = serde_json::to_vec(request).map_err(|error| {
                    Error::new(
                        ErrorCode::InvalidRequest,
                        format!("cannot encode the {} request: {error}", R::PATH),
                    )
                })?;
                self.send::<R>("", Some(&body))
            }
            Body::Query => self.send::<R>(&query_string(request)?, None),
            Body::None => self.send::<R>("", None),
        }
    }

    /// Call route `R`, which takes no request.
    pub(crate) fn get<R>(&self) -> Result<R::Reply, Error>
    where
        R: Route<Request = NoRequest>,
        R::Reply: DeserializeOwned,
    {
        self.send::<R>("", None)
    }

    fn send<R>(&self, query: &str, body: Option<&[u8]>) -> Result<R::Reply, Error>
    where
        R: Route,
        R::Reply: DeserializeOwned,
    {
        let target = format!("{}{query}", self.path(R::PATH)?);
        let request = self.request_bytes(R::METHOD, &target, body)?;
        let response = self.exchange(&request, R::METHOD == Method::Get)?;
        let (status, payload) = split_response(&response, R::PATH)?;
        if (200..300).contains(&status) {
            return serde_json::from_slice(payload).map_err(|error| {
                Error::new(
                    ErrorCode::Internal,
                    format!("the {} reply does not match the contract: {error}", R::PATH),
                )
            });
        }
        Err(match serde_json::from_slice::<ErrorEnvelope>(payload) {
            Ok(envelope) => envelope.error,
            Err(_) => Error::new(
                ErrorCode::for_status(status),
                format!(
                    "{} returned HTTP {status} without an error envelope: {}",
                    R::PATH,
                    String::from_utf8_lossy(payload).trim()
                ),
            ),
        })
    }

    /// The route path with each `{name}` replaced by its percent-encoded parameter.
    fn path(&self, template: &str) -> Result<String, Error> {
        let mut path = template.to_owned();
        for (name, value) in &self.params {
            path = path.replace(&format!("{{{name}}}"), &percent_encode(value));
        }
        if path.contains('{') {
            return Err(Error::new(
                ErrorCode::InvalidRequest,
                format!("route {template} needs a path parameter the call did not give"),
            ));
        }
        Ok(path)
    }

    fn request_bytes(
        &self,
        method: Method,
        target: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, Error> {
        let mut head = format!(
            "{} {target} HTTP/1.1\r\nHost: localhost\r\n{X_LASTDB_CLIENT}: lastdb\r\nX-LastDB-Request-Id: {}\r\n",
            method.as_str(),
            Uuid::new_v4()
        );
        for (name, value) in &self.headers {
            if value.contains(['\r', '\n']) {
                return Err(Error::new(
                    ErrorCode::InvalidRequest,
                    format!("header {name} holds a line break"),
                ));
            }
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        match body {
            Some(body) => head.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n",
                body.len()
            )),
            None if method == Method::Post => head.push_str("Content-Length: 0\r\n"),
            None => {}
        }
        head.push_str("Connection: close\r\n\r\n");
        let mut bytes = head.into_bytes();
        bytes.extend_from_slice(body.unwrap_or_default());
        Ok(bytes)
    }

    /// One request and its whole response. A GET whose read is refused at once as
    /// would-block is sent again, at most three times in all.
    fn exchange(&self, request: &[u8], retry: bool) -> Result<Vec<u8>, Error> {
        let started = Instant::now();
        let attempts = if retry { 3 } else { 1 };
        for attempt in 1..=attempts {
            let budget = self
                .timeout
                .saturating_sub(started.elapsed())
                .max(Duration::from_millis(1));
            match raw_io(&self.socket, request, budget) {
                Ok(response) => return Ok(response),
                Err(("read response", error, elapsed))
                    if attempt < attempts
                        && error.kind() == ErrorKind::WouldBlock
                        && elapsed < budget
                        && elapsed < Duration::from_secs(1) =>
                {
                    std::thread::sleep(Duration::from_millis(25 * attempt as u64));
                }
                Err((op, error, _)) => {
                    return Err(socket_error(&self.socket, op, &error, self.timeout))
                }
            }
        }
        unreachable!("the last attempt returns")
    }
}

/// Call route `R` on the socket at `socket` with the default deadline.
pub(crate) fn call<R>(socket: &Path, request: &R::Request) -> Result<R::Reply, Error>
where
    R: Route,
    R::Request: Serialize,
    R::Reply: DeserializeOwned,
{
    Client::at(socket).call::<R>(request)
}

/// One `/v1/read` item. An item error is the `Err` value; the `Ok` value is a records page or
/// a keys page.
pub(crate) fn read_one(client: &Client, item: ReadItem) -> Result<ReadResult, Error> {
    let mut reply = client.call::<ReadRoute>(&ReadRequest { reads: vec![item] })?;
    match (reply.results.pop(), reply.results.is_empty()) {
        (Some(ReadResult::Error(envelope)), true) => Err(envelope.error),
        (Some(page), true) => Ok(page),
        _ => Err(Error::new(
            ErrorCode::Internal,
            "the /v1/read reply does not hold exactly one result",
        )),
    }
}

/// One line for a refusal: the message, the code, and the write condition when there is one.
pub(crate) fn describe(error: &Error) -> String {
    let mut text = format!("{} ({})", error.message, error.code.as_str());
    if let Some(reason) = error.reason {
        text.push_str(&format!(" reason {}", reason.as_str()));
    }
    if let Some(index) = error.index {
        text.push_str(&format!(" index {index}"));
    }
    text
}

pub(crate) fn print_pretty_json<T: Serialize + ?Sized>(value: &T) {
    println!(
        "{}",
        serde_json::to_string_pretty(value).unwrap_or_default()
    );
}

pub(crate) fn probe_health(socket: &Path) -> Result<(), String> {
    Client::at(socket)
        .timeout(Duration::from_secs(2))
        .get::<HealthRoute>()
        .map(|_| ())
        .map_err(|error| describe(&error))
}

pub(crate) fn require_reachable(socket: &Path) -> Result<(), String> {
    probe_health(socket).map_err(|_| {
        format!(
            "lastdbd not reachable at {} — start the daemon first",
            socket.display()
        )
    })
}

/// The home and the owner socket the CLI talks to. `LASTDB_SOCKET_PATH` names the socket
/// when no `--data-dir` is given.
pub(crate) fn resolve_client_home_and_socket(
    data_dir: Option<PathBuf>,
) -> Result<(PathBuf, PathBuf), String> {
    let env_sock = data_dir
        .is_none()
        .then(|| std::env::var_os("LASTDB_SOCKET_PATH"))
        .flatten()
        .filter(|v| !v.is_empty());
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let sock = match env_sock {
        Some(p) => lastdb_node::profile::paths::expand_tilde_path(p)?,
        None => home.join(OWNER_SOCKET_FILE_NAME),
    };
    Ok((home, sock))
}

/// The build that serves registry commands, where its build string came from, and the app
/// API version it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunningNode {
    pub(crate) build: String,
    /// `socket` (the running node answered), `lastdbd` (the sibling binary), or `cli`.
    pub(crate) source: &'static str,
    pub(crate) app_api_version: u32,
}

/// The running node's build and app API version from `/api/version`. When no node answers,
/// the build of the sibling `lastdbd`, or of this CLI, and the app API version compiled in.
pub(crate) fn running_node(home: &Path) -> RunningNode {
    let sock = crate::app_sandbox::caller_is_sandboxed()
        .then(|| std::env::var_os("LASTDB_SOCKET_PATH"))
        .flatten()
        .filter(|v| !v.is_empty())
        .and_then(|v| lastdb_node::profile::paths::expand_tilde_path(v).ok())
        .unwrap_or_else(|| home.join(OWNER_SOCKET_FILE_NAME));
    if let Ok(version) = Client::at(sock)
        .timeout(Duration::from_secs(2))
        .get::<VersionRoute>()
    {
        return RunningNode {
            build: version.build,
            source: "socket",
            app_api_version: version.app_api_version,
        };
    }
    let app_api_version = lastdb_api::APP_API_VERSION;
    let sibling = std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(|p| p.join("lastdbd")));
    for c in sibling.into_iter().chain([PathBuf::from("lastdbd")]) {
        let Ok(out) = ProcessCommand::new(c)
            .arg("--version")
            .env("RUST_LOG", "off")
            .output()
        else {
            continue;
        };
        if !out.status.success() {
            continue;
        }
        for l in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(b) = l
                .trim()
                .strip_prefix("lastdbd ")
                .map(str::trim)
                .filter(|b| !b.is_empty())
            {
                return RunningNode {
                    build: b.to_string(),
                    source: "lastdbd",
                    app_api_version,
                };
            }
        }
    }
    RunningNode {
        build: lastdb_node::version::build_version().to_string(),
        source: "cli",
        app_api_version,
    }
}

type RawErr = (&'static str, std::io::Error, Duration);

fn raw_io(socket: &Path, bytes: &[u8], timeout: Duration) -> Result<Vec<u8>, RawErr> {
    let zero = |op| move |e| (op, e, Duration::ZERO);
    let mut s = UnixStream::connect(socket).map_err(zero("connect to daemon socket"))?;
    s.set_read_timeout(Some(timeout))
        .map_err(zero("set socket read timeout"))?;
    s.set_write_timeout(Some(timeout))
        .map_err(zero("set socket write timeout"))?;
    s.write_all(bytes).map_err(zero("write request"))?;
    let (mut resp, started) = (Vec::new(), Instant::now());
    s.read_to_end(&mut resp)
        .map_err(|e| ("read response", e, started.elapsed()))?;
    Ok(resp)
}

fn socket_error(socket: &Path, op: &str, err: &std::io::Error, timeout: Duration) -> Error {
    if matches!(
        err.kind(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
    ) {
        let secs = timeout.as_secs().max(1);
        return Error::new(
            ErrorCode::Busy,
            format!("client timeout after {secs}s while waiting to {op} (daemon may still be working). This is the CLI socket deadline, not node backpressure. Raise it with LASTDB_UDS_ADMIN_TIMEOUT_SECS=<secs> in the environment — the CLI and the daemon both read it, so server and client stay matched."),
        );
    }
    Error::new(
        ErrorCode::Internal,
        format!("failed to {op} at {}: {err}", socket.display()),
    )
}

/// The status code and the body of one HTTP response.
fn split_response<'a>(response: &'a [u8], route: &str) -> Result<(u16, &'a [u8]), Error> {
    let bad = |what: &str| Error::new(ErrorCode::Internal, format!("the {route} response {what}"));
    let end = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| bad("has no body"))?;
    let head = std::str::from_utf8(&response[..end]).map_err(|_| bad("headers are not UTF-8"))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| bad("has no status line"))?;
    Ok((status, &response[end + 4..]))
}

/// The query string of a `Body::Query` request: each present scalar member as `name=value`.
/// Query requests are flat structs of optional scalars; any other member shape is refused.
fn query_string<T: Serialize>(request: &T) -> Result<String, Error> {
    let refuse = |message: String| Error::new(ErrorCode::InvalidRequest, message);
    let members = match serde_json::to_value(request) {
        Ok(serde_json::Value::Object(members)) => members,
        Ok(_) => return Err(refuse("a query request must be an object".into())),
        Err(error) => return Err(refuse(format!("cannot encode the query request: {error}"))),
    };
    let mut parts = Vec::new();
    for (name, value) in members {
        let text = match value {
            serde_json::Value::Null => continue,
            serde_json::Value::String(text) => text,
            serde_json::Value::Bool(flag) => flag.to_string(),
            serde_json::Value::Number(number) => number.to_string(),
            _ => return Err(refuse(format!("query member {name} is not a scalar"))),
        };
        parts.push(format!(
            "{}={}",
            percent_encode(&name),
            percent_encode(&text)
        ));
    }
    Ok(if parts.is_empty() {
        String::new()
    } else {
        format!("?{}", parts.join("&"))
    })
}

fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
