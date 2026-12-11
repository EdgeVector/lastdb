#!/usr/bin/env python3
"""Generate the Rust SDK client from the two OpenAPI snapshots (--write / --check).

Inputs: contracts/snapshots/lastdb-app-api.openapi.json and
contracts/snapshots/lastdb-owner-api.openapi.json, read through scripts/ci/sdk_model.py, the
model the TypeScript generator (scripts/ci/ts_sdk_gen.py) reads too, so both clients have the
same methods.

Output: lastdb_app_client/src/generated.rs, the client: one method per operation and per
action, with the request and reply types of `lastdb_api` (re-exported), headers, typed
refusals, retries, list splitting and the socket rule. The only hand-written Rust is
lastdb_app_client/src/http.rs (`send` over a UnixStream) and lib.rs.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sdk_model  # noqa: E402
from sdk_model import pascal, snake  # noqa: E402

OUT = "lastdb_app_client/src/generated.rs"
REGENERATE = "python3 scripts/ci/rust_sdk_gen.py --write"
RUST_KEYWORDS = {"type", "match", "ref", "move", "self", "fn", "mod", "use", "loop", "where", "async", "await"}


def fail(where, message):
    raise SystemExit(f"rust-sdk-gen: {where}: {message}")


def rs_str(text):
    return '"' + str(text).replace("\\", "\\\\").replace('"', '\\"') + '"'


def doc(text, indent="    "):
    text = " ".join(str(text).split())
    out, line = [], ""
    for word in text.split(" "):
        if line and len(line) + 1 + len(word) > 92:
            out.append(line)
            line = word
        else:
            line = f"{line} {word}" if line else word
    if line:
        out.append(line)
    return "\n".join(f"{indent}/// {part}" for part in out)


def ident(name, where):
    if not re.match(r"^[a-z_][a-z0-9_]*$", name) or name in RUST_KEYWORDS:
        fail(where, f"{name!r} is not a usable Rust identifier")
    return name


HEAD = r'''//! The client: one method for each route of the app socket and the owner socket, and one for
//! each action of an action route (`<route>_<action>_action`). Every method sends the headers
//! its route declares, parses the reply as the route's contract type, returns each refusal as
//! an [`ApiError`] with its [`ErrorCode`], sends a retryable refusal again after `Retry-After`,
//! and splits a list over its declared limit into several calls.

use std::fmt;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::http;

@@REEXPORTS@@

/// The api version this client is generated for (`info.version` of the OpenAPI documents).
pub const GENERATED_API_VERSION: u32 = @@API_VERSION@@;

const _: () = assert!(
    lastdb_api::API_VERSION == GENERATED_API_VERSION,
    "the lastdb_api contract differs from the generated client; run @@REGENERATE@@"
);
const _: () = assert!(
    lastdb_api::APP_API_VERSION == @@APP_API_VERSION@@,
    "the lastdb_api contract differs from the generated client; run @@REGENERATE@@"
);

/// `x-lastdb-socket`: how a client finds the node's socket and the app id it acts as.
pub const SOCKET_RULE: lastdb_api::SocketRule = lastdb_api::SocketRule {
@@SOCKET@@
};

/// The result of a call.
pub type Result<T> = std::result::Result<T, Error>;

/// `x-lastdb-retryable`: the codes of a refusal made before the node changed anything, which
/// the same request can pass later.
pub const RETRYABLE_CODES: &[ErrorCode] = &[
@@RETRYABLE@@
];

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn user_home() -> Option<PathBuf> {
    variable("HOME").map(PathBuf::from)
}

fn expand_home(path: &str) -> PathBuf {
    if path == "~" {
        return user_home().unwrap_or_else(|| PathBuf::from(path));
    }
    if let (Some(rest), Some(home)) = (path.strip_prefix("~/"), user_home()) {
        return home.join(rest);
    }
    PathBuf::from(path)
}

/// The socket path: `LASTDB_SOCKET_PATH` when set, else the owner socket in `LASTDB_HOME`, else
/// in `~/.lastdb` ([`SOCKET_RULE`]).
///
/// # Errors
/// [`Error::NoSocket`] when no variable names a socket and `HOME` is not set.
pub fn socket_path() -> Result<PathBuf> {
    if let Some(path) = variable(SOCKET_RULE.path_env) {
        return Ok(expand_home(&path));
    }
    if let Some(home) = variable(SOCKET_RULE.home_env) {
        return Ok(expand_home(&home).join(SOCKET_RULE.owner_socket));
    }
    let home = user_home().ok_or_else(|| {
        Error::NoSocket(format!(
            "set {}: neither {} nor HOME is set",
            SOCKET_RULE.path_env, SOCKET_RULE.home_env
        ))
    })?;
    Ok(home.join(SOCKET_RULE.default_home).join(SOCKET_RULE.owner_socket))
}

/// The app id the launcher set (`LASTDB_APP`), trimmed, when set and not empty.
#[must_use]
pub fn app_id() -> Option<String> {
    variable(SOCKET_RULE.app_env)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// A refusal of the node: the contract error of one `ErrorEnvelope`, the HTTP status and the
/// `Retry-After` header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// The HTTP status. 200 for a failed item of a read list.
    pub status: u16,
    /// The refusal as the node sent it.
    pub error: lastdb_api::Error,
    /// Seconds from the `Retry-After` header, when the node sent one.
    pub retry_after: Option<u64>,
}

impl ApiError {
    /// The refusal of one failed item of a read list (status 200, no `Retry-After`).
    #[must_use]
    pub fn item(envelope: &ErrorEnvelope) -> Self {
        Self {
            status: 200,
            error: envelope.error.clone(),
            retry_after: None,
        }
    }

    /// The refusal code.
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        self.error.code
    }

    /// The same request can pass later ([`RETRYABLE_CODES`]).
    #[must_use]
    pub fn retryable(&self) -> bool {
        RETRYABLE_CODES.contains(&self.error.code)
    }

@@CODE_METHODS@@
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LastDB {} {}: {}",
            self.status,
            self.error.code.as_str(),
            self.error.message
        )
    }
}

/// Everything that can go wrong in a call.
#[derive(Debug)]
pub enum Error {
    /// No socket path could be found, or nothing is at the path.
    NoSocket(String),
    /// The connection failed, timed out, or broke. Never sent again: a write's outcome is
    /// unknown.
    Transport(String),
    /// The call was refused before it was sent.
    Request(String),
    /// The node refused the request.
    Api(Box<ApiError>),
    /// The node answered with a status or a body that is not the route's contract type.
    Unexpected(String),
    /// A list split over its limit failed in one part. The parts before it are committed;
    /// `completed` counts their items.
    Split { completed: usize, error: Box<Self> },
    /// The node speaks another version than this client.
    VersionMismatch {
        field: &'static str,
        client: u32,
        node: u32,
        build: String,
    },
}

impl Error {
    /// The node's refusal, also inside a failed part of a split list.
    #[must_use]
    pub fn api(&self) -> Option<&ApiError> {
        match self {
            Self::Api(error) => Some(error.as_ref()),
            Self::Split { error, .. } => error.api(),
            _ => None,
        }
    }

    /// The refusal code, when the node refused.
    #[must_use]
    pub fn code(&self) -> Option<ErrorCode> {
        self.api().map(ApiError::code)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSocket(message) => write!(f, "no LastDB socket: {message}"),
            Self::Transport(message) => write!(f, "LastDB transport: {message}"),
            Self::Request(message) => write!(f, "LastDB request refused by the client: {message}"),
            Self::Api(error) => write!(f, "{error}"),
            Self::Unexpected(message) => write!(f, "unexpected LastDB reply: {message}"),
            Self::Split { completed, error } => {
                write!(f, "a split list failed after {completed} items: {error}")
            }
            Self::VersionMismatch {
                field,
                client,
                node,
                build,
            } => write!(
                f,
                "the node (build {build}) speaks {field} {node}; this client speaks {client}"
            ),
        }
    }
}

impl std::error::Error for Error {}

/// `x-lastdb-retry`: how often and how long a retryable refusal is sent again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    /// Runs in all, the first one included. 1 sends once.
    pub attempts: u32,
    /// The wait before the second run when the node sent no `Retry-After`; it doubles on each
    /// run, up to eight times.
    pub first_delay: Duration,
    /// The longest `Retry-After` obeyed.
    pub max_wait: Duration,
}

impl Retry {
    /// The contract's retry policy.
    pub const DEFAULT: Self = Self {
        attempts: @@RETRY_ATTEMPTS@@,
        first_delay: Duration::from_millis(@@RETRY_DELAY_MS@@),
        max_wait: Duration::from_secs(@@RETRY_MAX_WAIT@@),
    };

    /// Send once; never again.
    pub const NONE: Self = Self {
        attempts: 1,
        ..Self::DEFAULT
    };

    fn wait(self, run: u32, retry_after: Option<u64>) -> Duration {
        retry_after.map_or_else(
            || {
                self.first_delay
                    .saturating_mul(1u32 << run.saturating_sub(1).min(3))
            },
            |seconds| Duration::from_secs(seconds).min(self.max_wait),
        )
    }
}

impl Default for Retry {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Options of one call. A route that does not read a header refuses its option.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CallOptions {
@@CALLER_FIELDS@@
    /// How long one socket read or write of this call may wait.
    pub timeout: Option<Duration>,
    /// The retry policy of this call.
    pub retry: Option<Retry>,
}

impl CallOptions {
    /// No option.
    pub const NONE: Self = Self {
@@CALLER_NONE@@
        timeout: None,
        retry: None,
    };

    fn caller(&self, header: CallerHeader) -> Option<&str> {
        match header {
@@CALLER_MATCH@@
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallerHeader {
@@CALLER_VARIANTS@@
}

const CALLER_HEADERS: &[CallerHeader] = &[@@CALLER_LIST@@];

#[derive(Debug, Clone, Copy)]
enum Source {
    ClientName,
    AppId,
    ProcessId,
    Caller(CallerHeader),
}

struct Header {
    name: &'static str,
    required: bool,
    source: Source,
}

struct RouteFacts {
    id: &'static str,
    method: &'static str,
    statuses: &'static [u16],
    headers: &'static [Header],
}

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

fn body<T: Serialize>(request: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(request).map_err(|error| Error::Request(format!("the request body: {error}")))
}

fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(body).chars().take(300).collect()
}

fn parse<T: DeserializeOwned>(route: &RouteFacts, reply: &http::Response) -> Result<T> {
    if !route.statuses.contains(&reply.status) {
        return Err(Error::Unexpected(format!(
            "{} answered status {}, which the contract does not name",
            route.id, reply.status
        )));
    }
    serde_json::from_slice(&reply.body).map_err(|error| {
        Error::Unexpected(format!(
            "{} (HTTP {}) is not the contract type: {error}: {}",
            route.id,
            reply.status,
            snippet(&reply.body)
        ))
    })
}

/// The joined reply of a split list, as the route's reply type.
fn retype<A: Serialize, B: DeserializeOwned>(route: &RouteFacts, joined: &A) -> Result<B> {
    let bytes = body(joined)?;
    serde_json::from_slice(&bytes).map_err(|error| {
        Error::Unexpected(format!("{}: the joined reply: {error}", route.id))
    })
}

fn refusal(route: &RouteFacts, reply: &http::Response) -> Result<ApiError> {
    let envelope: ErrorEnvelope = serde_json::from_slice(&reply.body).map_err(|error| {
        Error::Unexpected(format!(
            "{} answered HTTP {} with a body that is not an ErrorEnvelope: {error}: {}",
            route.id,
            reply.status,
            snippet(&reply.body)
        ))
    })?;
    let retry_after = reply
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok());
    Ok(ApiError {
        status: reply.status,
        error: envelope.error,
        retry_after,
    })
}

fn encode_path(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn with_query(path: &str, query: &[(&str, String)]) -> String {
    if query.is_empty() {
        return path.to_owned();
    }
    let pairs: Vec<String> = query
        .iter()
        .map(|(name, value)| format!("{name}={}", encode_path(value)))
        .collect();
    format!("{path}?{}", pairs.join("&"))
}

fn split_error(completed: usize, error: Error) -> Error {
    Error::Split {
        completed,
        error: Box::new(error),
    }
}

/// A connection to a node's Unix socket. Each call opens the socket, sends one request and
/// reads the reply, so a `Client` is cheap to clone and share between threads.
#[derive(Debug, Clone)]
pub struct Client {
    socket: PathBuf,
    client_name: String,
    app_id: Option<String>,
    timeout: Duration,
    retry: Retry,
}

impl Client {
    /// Find the socket by [`socket_path`] and name this client (`X-LastDB-Client`). The app id
    /// is [`app_id`].
    ///
    /// # Errors
    /// [`Error::NoSocket`] when the path is unknown or no socket is there.
    pub fn connect(client_name: &str) -> Result<Self> {
        let socket = socket_path()?;
        if !socket.exists() {
            return Err(Error::NoSocket(format!(
                "nothing at {}; set {}",
                socket.display(),
                SOCKET_RULE.path_env
            )));
        }
        Ok(Self::at(&socket, client_name))
    }

    /// A client for the socket at `socket`. Nothing is checked until the first call.
    #[must_use]
    pub fn at(socket: &Path, client_name: &str) -> Self {
        Self {
            socket: socket.to_path_buf(),
            client_name: client_name.to_owned(),
            app_id: app_id(),
            timeout: DEFAULT_TIMEOUT,
            retry: Retry::DEFAULT,
        }
    }

    /// Send `app_id` as `X-LastDB-App`, or none when it is empty.
    #[must_use]
    pub fn with_app_id(mut self, app_id: &str) -> Self {
        let trimmed = app_id.trim();
        self.app_id = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        self
    }

    /// How long one socket read or write may wait (default 30 s).
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The retry policy of every call (default [`Retry::DEFAULT`]).
    #[must_use]
    pub fn with_retry(mut self, retry: Retry) -> Self {
        self.retry = retry;
        self
    }

    /// The socket this client talks to.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// The app id this client sends as `X-LastDB-App`.
    #[must_use]
    pub fn app_id(&self) -> Option<&str> {
        self.app_id.as_deref()
    }

    /// `GET /api/version`, and [`Error::VersionMismatch`] when the node's versions are not
    /// this client's.
    ///
    /// # Errors
    /// [`Error::VersionMismatch`], or what [`Client::version`] returns.
    pub fn check_version(&self) -> Result<VersionReply> {
        let node = self.version(&CallOptions::NONE)?;
        for (field, client, reported) in [
            ("api_version", lastdb_api::API_VERSION, node.api_version),
            ("app_api_version", lastdb_api::APP_API_VERSION, node.app_api_version),
        ] {
            if client != reported {
                return Err(Error::VersionMismatch {
                    field,
                    client,
                    node: reported,
                    build: node.build,
                });
            }
        }
        Ok(node)
    }

@@METHODS@@

    fn headers(&self, route: &RouteFacts, options: &CallOptions) -> Result<Vec<(String, String)>> {
        for header in CALLER_HEADERS {
            let declared = route
                .headers
                .iter()
                .any(|h| matches!(h.source, Source::Caller(c) if c == *header));
            if options.caller(*header).is_some() && !declared {
                return Err(Error::Request(format!(
                    "{} does not read the header of the option {header:?}",
                    route.id
                )));
            }
        }
        let mut out = Vec::with_capacity(route.headers.len());
        for header in route.headers {
            let value = match header.source {
                Source::ClientName => Some(self.client_name.clone()),
                Source::AppId => self.app_id.clone(),
                Source::ProcessId => Some(std::process::id().to_string()),
                Source::Caller(caller) => options.caller(caller).map(str::to_owned),
            };
            match value.filter(|value| !value.is_empty()) {
                Some(value) => out.push((header.name.to_owned(), value)),
                None if header.required => {
                    return Err(Error::Request(format!(
                        "{} requires the header {}",
                        route.id, header.name
                    )));
                }
                None => {}
            }
        }
        Ok(out)
    }

    /// One request, sent again on a retryable refusal. A 2xx status returns; any other is the
    /// node's refusal.
    fn exchange(
        &self,
        route: &RouteFacts,
        path: &str,
        body: Option<&[u8]>,
        options: &CallOptions,
    ) -> Result<http::Response> {
        let headers = self.headers(route, options)?;
        let timeout = options.timeout.unwrap_or(self.timeout);
        if timeout.is_zero() {
            return Err(Error::Request("the timeout must be greater than zero".into()));
        }
        let retry = options.retry.unwrap_or(self.retry);
        let mut run = 1;
        loop {
            let reply = http::send(&self.socket, route.method, path, &headers, body, timeout)
                .map_err(|error| {
                    Error::Transport(format!(
                        "{} {path} on {}: {error}",
                        route.method,
                        self.socket.display()
                    ))
                })?;
            if (200..300).contains(&reply.status) {
                return Ok(reply);
            }
            let failure = refusal(route, &reply)?;
            if !failure.retryable() || run >= retry.attempts {
                return Err(Error::Api(Box::new(failure)));
            }
            sleep(retry.wait(run, failure.retry_after));
            run += 1;
        }
    }
}

mod routes {
    use super::{CallerHeader, Header, RouteFacts, Source};

@@ROUTES@@
}
'''


def header_line(header):
    if header["source"] == "caller":
        source = f"Source::Caller(CallerHeader::{pascal(header['rust_option'])})"
    else:
        source = f"Source::{pascal(header['source'])}"
    return (
        f"        Header {{\n            name: {rs_str(header['name'])},\n"
        f"            required: {str(header['required']).lower()},\n            source: {source},\n        }},"
    )


def route_const(op):
    statuses = ", ".join(op["responses"])
    lines = [
        f"    /// `{op['method']} {op['path']}`.",
        f"    pub(super) const {op['const_name']}: RouteFacts = RouteFacts {{",
        f"        id: {rs_str(op['id'])},",
        f"        method: {rs_str(op['method'])},",
        f"        statuses: &[{statuses}],",
        "        headers: &[",
        *[header_line(h) for h in op["headers"]],
        "        ],",
        "    };",
    ]
    return "\n".join(lines)


def path_expr(op):
    if not op["path_params"]:
        return rs_str(op["path"])
    template = re.sub(r"\{[A-Za-z_]+\}", "{}", op["path"])
    args = ", ".join(f"encode_path({ident(p, op['id'])})" for p in op["path_params"])
    return f"format!({rs_str(template)}, {args})"


def path_arg(op):
    return "&path" if op["path_params"] else "path"


def batch_block(op, schemas):
    b = op["batch"]
    path_arg_ = path_arg(op)
    field, reply_field, limit = b["field"], b["reply_field"], b["limit"]
    joined_type = b["schema"]
    route = f"routes::{op['const_name']}"
    status = int(b["status"])
    sum_line = ""
    if b["sum_field"]:
        sum_line = f"\n                    joined.{b['sum_field']} += answer.{b['sum_field']};"
    finish = "Ok(joined)" if joined_type == op["reply"] else f"retype(&{route}, &joined)"
    return f'''        if request.{field}.len() > {limit} {{
            let mut template = request.clone();
            template.{field} = Vec::new();
            let mut joined: Option<{joined_type}> = None;
            let mut completed = 0usize;
            for chunk in request.{field}.chunks({limit}) {{
                let mut part = template.clone();
                part.{field} = chunk.to_vec();
                let answer: {joined_type} = body(&part)
                    .and_then(|body| self.exchange(&{route}, {path_arg_}, Some(body.as_slice()), options))
                    .and_then(|reply| {{
                        if reply.status == {status} {{
                            parse(&{route}, &reply)
                        }} else {{
                            Err(Error::Unexpected(format!(
                                "{op['id']} answered {{}} to one part of a split list; expected {status}",
                                reply.status
                            )))
                        }}
                    }})
                    .map_err(|error| split_error(completed, error))?;
                if let Some(joined) = joined.as_mut() {{
                    joined.{reply_field}.extend(answer.{reply_field});{sum_line}
                }} else {{
                    joined = Some(answer);
                }}
                completed += chunk.len();
            }}
            let joined = joined
                .filter(|joined| joined.{reply_field}.len() == request.{field}.len())
                .ok_or_else(|| {{
                    Error::Unexpected(format!(
                        "{op['id']}: the joined reply does not answer {{}} items",
                        request.{field}.len()
                    ))
                }})?;
            return {finish};
        }}
'''


def _query_text(q, expr):
    """A String from a query value: clone a string, format anything else (bool, integer)."""
    types = (q.get("schema") or {}).get("type")
    is_string = types == "string" or (isinstance(types, list) and "string" in types)
    return f"{expr}.clone()" if is_string else f"{expr}.to_string()"


def query_lines(op):
    lines = ["        let mut query: Vec<(&str, String)> = Vec::new();"]
    for q in op["query"]:
        name = ident(q["name"], op["id"])
        if q["required"]:
            lines.append(f"        query.push(({rs_str(q['name'])}, {_query_text(q, 'request.' + name)}));")
        else:
            lines.append(
                f"        if let Some(value) = &request.{name} {{\n"
                f"            query.push(({rs_str(q['name'])}, {_query_text(q, 'value')}));\n"
                f"        }}"
            )
    return "\n".join(lines)


def method(op, schemas, name, request_type, reply_type, action=None):
    args = ["&self"]
    args += [f"{ident(p, op['id'])}: &str" for p in op["path_params"]]
    route = f"routes::{op['const_name']}"
    body_lines = []
    if op["body"] == "query":
        args.append(f"request: &{request_type}")
        body_lines.append(query_lines(op))
        base = f"&{path_expr(op)}" if op["path_params"] else path_expr(op)
        body_lines.append(f"        let path = with_query({base}, &query);")
        send = f"        let reply = self.exchange(&{route}, &path, None, options)?;"
    else:
        body_lines.append(f"        let path = {path_expr(op)};")
        if op["body"] == "json":
            args.append(f"request: &{request_type}")
            if op["batch"] and action is None:
                body_lines.append(batch_block(op, schemas).rstrip("\n"))
            body_lines.append("        let body = body(request)?;")
            send = f"        let reply = self.exchange(&{route}, {path_arg(op)}, Some(body.as_slice()), options)?;"
        elif op["body"] == "optional_json":
            args.append(f"request: Option<&{request_type}>")
            body_lines.append("        let body = request.map(body).transpose()?;")
            send = f"        let reply = self.exchange(&{route}, {path_arg(op)}, body.as_deref(), options)?;"
        else:
            send = f"        let reply = self.exchange(&{route}, {path_arg(op)}, None, options)?;"
    args.append("options: &CallOptions")
    if action is not None:
        summary = f"`{op['method']} {op['path']}` action `{action['action']}`. {op['summary']}"
    else:
        summary = f"`{op['method']} {op['path']}`. {op['summary']}"
    signature = f"    pub fn {name}({', '.join(args)}) -> Result<{reply_type}> {{"
    return "\n".join([
        doc(summary),
        "    ///",
        "    /// # Errors",
        "    /// A transport failure, the node's refusal, or a reply that is not the contract type.",
        signature,
        *body_lines,
        send,
        f"        parse(&{route}, &reply)",
        "    }",
    ])


def item_types(schemas, schema_name, field):
    prop = ((schemas.get(schema_name) or {}).get("properties") or {}).get(field) or {}
    ref = (prop.get("items") or {}).get("$ref", "")
    return [ref.rsplit("/", 1)[-1]] if ref.startswith(sdk_model.REF_PREFIX) else []


def generate(model):
    schemas = model["schemas"]
    errors = model["errors"]
    names = {"ErrorCode", "ErrorEnvelope", "ErrorDetail", "ErrorReason", "VersionReply"}
    methods, consts = [], []
    for op in model["operations"]:
        consts.append(route_const(op))
        request_type = op["rust_request"]
        for type_name in (request_type, op["reply"]):
            if type_name:
                names.add(type_name)
        if op["batch"]:
            names.add(op["batch"]["schema"])
            names.update(item_types(schemas, op["request"], op["batch"]["field"]))
            names.update(item_types(schemas, op["batch"]["schema"], op["batch"]["reply_field"]))
        methods.append(method(op, schemas, op["rust_name"], request_type, op["reply"]))
        for action in op["actions"]:
            names.update((action["request"], action["reply"]))
            methods.append(method(op, schemas, action["rust_name"], action["request"], action["reply"], action))
    reexports = "pub use lastdb_api::{\n" + "".join(f"    {n},\n" for n in sorted(names)) + "};"
    code_methods = []
    for code in errors["codes"]:
        code_methods.append(
            f"    /// The refusal code `{code}`.\n    #[must_use]\n"
            f"    pub fn is_{snake(code)}(&self) -> bool {{\n"
            f"        self.error.code == ErrorCode::{pascal(code)}\n    }}"
        )
    caller = model["caller_headers"]
    caller_fields = "\n".join(f"    /// `{h['name']}`.\n    pub {h['rust_option']}: Option<String>," for h in caller)
    caller_none = "\n".join(f"        {h['rust_option']}: None," for h in caller)
    caller_match = "\n".join(
        f"            CallerHeader::{pascal(h['rust_option'])} => self.{h['rust_option']}.as_deref()," for h in caller
    )
    caller_variants = "\n".join(f"    {pascal(h['rust_option'])}," for h in caller)
    caller_list = ", ".join(f"CallerHeader::{pascal(h['rust_option'])}" for h in caller)
    socket = "\n".join(f"    {key}: {rs_str(value)}," for key, value in model["socket"].items())
    retry = errors["retry"]
    text = (
        HEAD.replace("@@REEXPORTS@@", reexports)
        .replace("@@API_VERSION@@", str(model["api_version"]))
        .replace("@@APP_API_VERSION@@", str(model["app_api_version"]))
        .replace("@@REGENERATE@@", REGENERATE)
        .replace("@@SOCKET@@", socket)
        .replace("@@RETRYABLE@@", "\n".join(f"    ErrorCode::{pascal(c)}," for c in errors["retryable"]))
        .replace("@@CODE_METHODS@@", "\n\n".join(code_methods))
        .replace("@@RETRY_ATTEMPTS@@", str(retry["attempts"]))
        .replace("@@RETRY_DELAY_MS@@", str(retry["first_delay_ms"]))
        .replace("@@RETRY_MAX_WAIT@@", str(retry["max_wait_secs"]))
        .replace("@@CALLER_FIELDS@@", caller_fields)
        .replace("@@CALLER_NONE@@", caller_none)
        .replace("@@CALLER_MATCH@@", caller_match)
        .replace("@@CALLER_VARIANTS@@", caller_variants)
        .replace("@@CALLER_LIST@@", caller_list)
        .replace("@@METHODS@@", "\n\n".join(methods))
        .replace("@@ROUTES@@", "\n\n".join(consts))
    )
    head = (
        "// GENERATED by scripts/ci/rust_sdk_gen.py --write. Do not edit.\n"
        f"// Source: {sdk_model.APP_API} and {sdk_model.OWNER_API}.\n"
        f"// Regenerate: {REGENERATE}\n"
        "// lint:file-size-ok generated from the OpenAPI snapshots\n\n"
    )
    return {OUT: rustfmt(head + text)}


def rustfmt(text):
    """Format the generated file the way `cargo fmt` does, so the fmt check accepts it."""
    try:
        done = subprocess.run(
            ["rustfmt", "--edition", "2021", "--emit", "stdout"],
            input=text, capture_output=True, text=True, cwd=sdk_model.ROOT, check=False,
        )
    except OSError as error:
        fail("rustfmt", f"cannot run rustfmt: {error}")
    if done.returncode != 0:
        fail("rustfmt", done.stderr.strip() or f"exit {done.returncode}")
    return done.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="regenerate the Rust client")
    mode.add_argument("--check", action="store_true", help="fail when the Rust client differs")
    parser.add_argument("--snapshots", help="read the two OpenAPI documents from this directory")
    parser.add_argument("--out", help="with --write, write under this directory instead of the repository")
    args = parser.parse_args()
    model = sdk_model.build(*sdk_model.load(args.snapshots))
    return sdk_model.check_outputs("rust_sdk_gen", generate(model), args.write, args.out)


if __name__ == "__main__":
    sys.exit(main())
