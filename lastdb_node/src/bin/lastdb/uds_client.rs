//! The typed client of the `lastdb` CLI.
// lint:file-size-ok one typed client: the call path, the error envelope and its CLI rendering stay together
//!
//! Every call names one contract route (`lastdb_api::route::*Route`), sends that route's
//! request type and returns that route's reply type. A non-2xx status is the contract
//! `ErrorEnvelope`; its `Error` is the `Err` value. A socket failure is an `Error` too:
//! `busy` for a client timeout, `internal` for anything else. An owner or app route on an
//! incompatible daemon is `version_mismatch` (`build_check`).

#[path = "../../../../lastdb_app_client/src/framing.rs"]
mod framing;

use lastdb_api::limits::headers::X_LASTDB_CLIENT;
use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::read::{ReadItem, ReadRequest, ReadResult};
use lastdb_api::route::ReadRoute;
use lastdb_api::{Body, Error, ErrorCode, ErrorEnvelope, Method, NoRequest, Route};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How the message of a 2xx reply that is not the route's reply type reads.
const NOT_THE_CONTRACT: &str = "does not match the contract";
/// Refusal returned by `calling_app::serve` when a path is not a current app route.
pub(super) const APP_SOCKET_ONLY_APP_API: &str = "the app socket serves only the app API";

/// One Unix socket of a node, with the deadline, extra headers and path parameters of the
/// calls made through it.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    socket: PathBuf,
    client_name: &'static str,
    timeout: Duration,
    headers: Vec<(&'static str, String)>,
    /// Skip the one-build check (`build_check`).
    any_build: bool,
    /// Use the app-route namespace of pre-v5 daemons for the explicit home migration client.
    legacy_app_routes: Option<(String, String)>,
    /// Name this database in the path of an owner route, for a daemon whose owner API
    /// predates the `database` member (`previous_database_path`).
    previous_database: Option<String>,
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
            client_name: "lastdb",
            timeout: lastdb_node::lastdb_uds::admin_handler_timeout(),
            headers: Vec::new(),
            any_build: false,
            legacy_app_routes: None,
            previous_database: None,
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
                self.send::<R>(request, "", Some(&body))
            }
            Body::Query => self.send::<R>(request, &query_string(request)?, None),
            Body::None => self.send::<R>(request, "", None),
        }
    }

    /// Call route `R`, which takes no request.
    pub(crate) fn get<R>(&self) -> Result<R::Reply, Error>
    where
        R: Route<Request = NoRequest>,
        R::Reply: DeserializeOwned,
    {
        self.send::<R>(&NoRequest, "", None)
    }

    fn send<R>(
        &self,
        original: &R::Request,
        query: &str,
        body: Option<&[u8]>,
    ) -> Result<R::Reply, Error>
    where
        R: Route,
        R::Reply: DeserializeOwned,
    {
        build_check::check::<R>(self)?;
        let path = self.previous_database_route::<R>(self.path(R::PATH)?);
        if self.legacy_app_routes.is_some() {
            // A daemon from before versioned route paths: send the alias form at once.
            let old = lastdb_api::route::alias_form(&path).unwrap_or(path);
            return self.send_to::<R>(original, &self.legacy_path::<R>(old), query, body);
        }
        match self.send_to::<R>(original, &path, query, body) {
            // A daemon of another build that predates versioned route paths (or serves another
            // app API version) answers the current path with 404. Cross-build callers send the
            // alias form once more. Nothing ran for the first request.
            Err(error)
                if self.any_build
                    && error.code == ErrorCode::NotFound
                    && (error.message == lastdb_node::lastdb_uds::UNKNOWN_ROUTE
                        || (R::INFO.surface == lastdb_api::route::Surface::App
                            && error.message == APP_SOCKET_ONLY_APP_API)) =>
            {
                match lastdb_api::route::alias_form(&path) {
                    Some(old) => self.send_to::<R>(original, &old, query, body),
                    None => Err(error),
                }
            }
            reply => reply,
        }
    }

    fn send_to<R>(
        &self,
        original: &R::Request,
        path: &str,
        query: &str,
        body: Option<&[u8]>,
    ) -> Result<R::Reply, Error>
    where
        R: Route,
        R::Reply: DeserializeOwned,
    {
        let target = format!("{path}{query}");
        let request = self.request_bytes(R::METHOD, &target, body)?;
        let response = self.exchange(&request, R::METHOD == Method::Get)?;
        let mut fields = [httparse::EMPTY_HEADER; framing::MAX_HEADERS];
        let reply = framing::parse(&response, &mut fields).map_err(|err| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid {} response: {err}", R::PATH),
            )
        })?;
        let status = reply.status;
        drop(reply.headers);
        let payload = reply.body.as_ref();
        if let Some(reply) = R::decode_for(original, status, payload) {
            return reply.map_err(|error| {
                Error::new(
                    ErrorCode::Internal,
                    format!("the {} reply {NOT_THE_CONTRACT}: {error}", R::PATH),
                )
            });
        }
        Err(match serde_json::from_slice::<ErrorEnvelope>(payload) {
            Ok(envelope)
                if envelope.error.code.http_status() == status
                    && R::INFO.surface.allows_error(envelope.error.code) =>
            {
                envelope.error
            }
            // A daemon of an older build answers an unknown route in its own envelope, which
            // may lack members this build requires; the message alone says the route is unknown.
            Ok(_) | Err(_) if status == 404 && older_404_message(payload).is_some() => Error::new(
                ErrorCode::NotFound,
                older_404_message(payload).unwrap_or(lastdb_node::lastdb_uds::UNKNOWN_ROUTE),
            ),
            Ok(_) | Err(_) => Error::new(
                ErrorCode::Internal,
                format!("the {} reply {NOT_THE_CONTRACT} at HTTP {status}", R::PATH),
            ),
        })
    }

    /// Route paths with a placeholder need a dedicated method such as `get_schema`.
    fn path(&self, template: &str) -> Result<String, Error> {
        if template.contains('{') {
            return Err(Error::new(
                ErrorCode::InvalidRequest,
                format!("route {template} has a path parameter the CLI does not fill"),
            ));
        }
        Ok(template.to_owned())
    }

    fn request_bytes(
        &self,
        method: Method,
        target: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, Error> {
        let mut head = format!(
            "{} {target} HTTP/1.1\r\nHost: localhost\r\n{X_LASTDB_CLIENT}: {}\r\n",
            method.as_str(),
            self.client_name,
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

/// One `/app/v6/read` item. An item error is the `Err` value; the `Ok` value is a records page or
/// a keys page.
pub(crate) fn read_one(client: &Client, item: ReadItem) -> Result<ReadResult, Error> {
    let mut reply = client.call::<ReadRoute>(&ReadRequest { reads: vec![item] })?;
    match (reply.results.pop(), reply.results.is_empty()) {
        (Some(ReadResult::Error(envelope)), true) => Err(envelope.error),
        (Some(page), true) => Ok(page),
        _ => Err(Error::new(
            ErrorCode::Internal,
            format!(
                "the {} reply does not hold exactly one result",
                <ReadRoute as Route>::PATH
            ),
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

/// Set once a command printed its JSON document. A failure after that (a plan that waits for
/// consent) keeps that one document on stdout and does not add the error envelope.
pub(crate) static JSON_PRINTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn print_pretty_json<T: Serialize + ?Sized>(value: &T) {
    JSON_PRINTED.store(true, std::sync::atomic::Ordering::Relaxed);
    println!(
        "{}",
        serde_json::to_string_pretty(value).unwrap_or_default()
    );
}

/// A list output: one object whose `items` holds the list, never a top-level array.
pub(crate) fn print_items<T: Serialize>(items: &[T]) {
    print_pretty_json(&lastdb_api::cli::CliItems { items });
}

#[path = "uds_client/build_check.rs"]
mod build_check;
#[path = "uds_client/mcp.rs"]
mod mcp;
#[path = "uds_client/probe.rs"]
mod probe;
pub(crate) use probe::{
    is_app_socket_refusal, probe_health, require_reachable, resolve_client_home_and_socket,
    running_node, RunningNode,
};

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

/// The 404 refusal of a daemon of another build, read only for its message.
#[derive(serde::Deserialize)]
struct OlderRefusal {
    error: OlderRefusalError,
}

#[derive(serde::Deserialize)]
struct OlderRefusalError {
    message: String,
}

/// Known 404 unknown-route message from another build's error envelope.
fn older_404_message(payload: &[u8]) -> Option<&'static str> {
    let refusal = serde_json::from_slice::<OlderRefusal>(payload).ok()?;
    match refusal.error.message.as_str() {
        lastdb_node::lastdb_uds::UNKNOWN_ROUTE => Some(lastdb_node::lastdb_uds::UNKNOWN_ROUTE),
        APP_SOCKET_ONLY_APP_API => Some(APP_SOCKET_ONLY_APP_API),
        _ => None,
    }
}
