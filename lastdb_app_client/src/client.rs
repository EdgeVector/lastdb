//! The client: one blocking call for each app API call.

use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

use crate::app_bind::{AppBind, AppBindReply};
use crate::changes::{Changes, ChangesReply};
use crate::contract::APP_API_READS_PER_REQUEST;
use crate::discover::{self, is_shared_app_socket_path};
use crate::error::{ApiError, Error, Result};
use crate::http::{self, Request, Response};
use crate::schemas::LoadedSchema;
use crate::wire::{read_body, write_body, Answer, Read, Write, Written};

/// The most reads one `read` list holds (`x-lastdb-limits.reads_per_request`).
pub const READS_PER_REQUEST: usize = APP_API_READS_PER_REQUEST;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
enum AppHeader {
    Inherited(Option<String>),
    Explicit(Option<String>),
}

/// The node's answer to `GET /api/version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub api_version: u32,
    pub min_supported_api_version: Option<u32>,
    pub build: Option<String>,
    pub capabilities: BTreeMap<String, bool>,
    pub extensions: Vec<String>,
    pub instance_id: Option<String>,
    pub app_api_version: Option<u32>,
    pub min_supported_app_api_version: Option<u32>,
    pub current_outbox_format_version: Option<u32>,
    pub min_supported_outbox_format_version: Option<u32>,
}

/// A connection to a node's Unix socket. Each call opens the socket, sends one request and reads
/// the reply, so a `Client` is cheap to clone and share between threads.
#[derive(Debug, Clone)]
pub struct Client {
    socket: PathBuf,
    client_name: String,
    app: AppHeader,
    timeout: Duration,
}

impl Client {
    /// Find the socket by [`discover::socket_path`] and name this client (`X-LastDB-Client`).
    /// When `LASTDB_APP` (or `LASTDB_APP_ID`) is set, each request also sends `X-LastDB-App`.
    ///
    /// # Errors
    /// [`Error::NoSocket`] when the path is unknown or no socket is there.
    pub fn connect(client_name: &str) -> Result<Self> {
        let socket = discover::socket_path()?;
        if !socket.exists() {
            return Err(Error::NoSocket(format!(
                "nothing at {}; set LASTDB_SOCKET_PATH",
                socket.display()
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
            app: AppHeader::Inherited(env_app_id()),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Set `X-LastDB-App` (or omit it on every socket when `app_id` is empty), overriding
    /// `LASTDB_APP`, `LASTDB_APP_ID`, and the `apps.sock` `client_name` fallback.
    #[must_use]
    pub fn with_app_id(mut self, app_id: &str) -> Self {
        let trimmed = app_id.trim();
        self.app = AppHeader::Explicit((!trimmed.is_empty()).then(|| trimmed.to_owned()));
        self
    }

    /// Max socket read/write wait per call (default 30s; zero fails with [`Error::Request`]).
    /// On write timeout the outcome is unknown: read before resending (retry helpers never resend).
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The socket this client talks to.
    #[must_use]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// `GET /api/version`, served on `folddb.sock` and bound per-app capability sockets
    /// (`/tmp/lastdb-app-<uuid>/<N>`), though not shared `apps.sock` (where the launcher
    /// already refuses to start an app on a node that is too old).
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or a reply with no `api_version`.
    pub fn version(&self) -> Result<Version> {
        let reply = self.call("GET", "/api/version", None, &[])?;
        let body = json(&reply)?;
        let number = |name: &str| {
            body.get(name)
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
        };
        let text = |name: &str| body.get(name).and_then(Value::as_str).map(str::to_owned);
        let api_version = number("api_version").ok_or_else(|| {
            Error::Unexpected(format!("the version reply has no api_version: {body}"))
        })?;
        let capabilities = body
            .get("capabilities")
            .and_then(Value::as_object)
            .map(|map| {
                map.iter()
                    .filter_map(|(k, v)| v.as_bool().map(|on| (k.clone(), on)))
                    .collect()
            })
            .unwrap_or_default();
        let extensions = body
            .get("extensions")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        Ok(Version {
            api_version,
            min_supported_api_version: number("min_supported_api_version"),
            build: text("build"),
            capabilities,
            extensions,
            instance_id: text("instance_id"),
            app_api_version: number("app_api_version"),
            min_supported_app_api_version: number("min_supported_app_api_version"),
            current_outbox_format_version: number("current_outbox_format_version"),
            min_supported_outbox_format_version: number("min_supported_outbox_format_version"),
        })
    }

    /// [`Client::version`], and [`Error::NodeTooOld`] when the node reports less than `required`.
    /// This crate's own number is [`crate::API_VERSION`].
    ///
    /// # Errors
    /// [`Error::NodeTooOld`], or what [`Client::version`] returns.
    pub fn require_api_version(&self, required: u32) -> Result<Version> {
        let version = self.version()?;
        if version.api_version < required {
            return Err(Error::NodeTooOld {
                required,
                reported: version.api_version,
                build: version.build,
            });
        }
        Ok(version)
    }

    /// `POST /v1/read`: one answer for each read, in order. At most [`READS_PER_REQUEST`] reads.
    /// A read that fails is an [`Answer::Error`]; the others in the list are good.
    ///
    /// # Errors
    /// [`Error::Request`] for an empty list or more than 64 reads; a transport failure or a
    /// refusal of the whole list.
    pub fn read(&self, reads: &[Read]) -> Result<Vec<Answer>> {
        if reads.is_empty() || reads.len() > READS_PER_REQUEST {
            return Err(Error::Request(format!(
                "a read list holds 1 to {READS_PER_REQUEST} reads, not {}",
                reads.len()
            )));
        }
        let reply = self.app_call("/v1/read", &read_body(reads), &[])?;
        let body = json(&reply)?;
        let results = body
            .get("results")
            .and_then(Value::as_array)
            .filter(|results| results.len() == reads.len())
            .ok_or_else(|| {
                Error::Unexpected(format!("the read reply does not answer each read: {body}"))
            })?;
        results.iter().map(Answer::parse).collect()
    }

    /// `POST /v1/write`: the list commits all or nothing. `idempotency_key`, a lowercase UUID,
    /// names a proposal: a retry with the same key and body finds the one already signed.
    ///
    /// # Errors
    /// [`Error::Request`] for an empty or over-limit list; [`Error::Conflict`] when a condition did
    /// not hold (`reason` `exists`, `absent` or `revision`, and the `index` of the mutation); other
    /// refusals as [`Error::Api`].
    pub fn write(&self, mutations: &[Write], idempotency_key: Option<&str>) -> Result<Written> {
        let limit = crate::batch::MAX_MUTATIONS_PER_REQUEST;
        if mutations.is_empty() || mutations.len() > limit {
            return Err(Error::Request(format!(
                "a write list holds 1 to {limit} mutations, not {}",
                mutations.len()
            )));
        }
        let headers: Vec<(&str, String)> = idempotency_key
            .map(|key| ("Idempotency-Key", key.to_owned()))
            .into_iter()
            .collect();
        let reply = self.app_call("/v1/write", &write_body(mutations), &headers)?;
        Written::parse(reply.status, &json(&reply)?, mutations.len())
    }

    /// `POST /v1/x/app_bind`: bind a capability socket for a registered app.
    ///
    /// Sends `X-LastDB-Consumer-Pid` so `lastdbd` retains the bound socket while this process
    /// remains alive. When connecting to the returned child socket from a process with
    /// `LASTDB_APP` set, call [`Client::with_app_id`] with the child app id or `""`.
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn app_bind(&self, request: &AppBind) -> Result<AppBindReply> {
        let body = serde_json::to_value(request).map_err(|e| Error::Request(e.to_string()))?;
        let headers = [("X-LastDB-Consumer-Pid", std::process::id().to_string())];
        let reply = self.app_call("/v1/x/app_bind", &body, &headers)?;
        serde_json::from_value(json(&reply)?).map_err(|e| Error::Unexpected(e.to_string()))
    }

    /// `POST /v1/x/changes`: the changed record keys after a saved position.
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn changes(&self, request: &Changes) -> Result<ChangesReply> {
        let body = serde_json::to_value(request)
            .map_err(|error| Error::Request(format!("the changes request: {error}")))?;
        let reply = self.app_call("/v1/x/changes", &body, &[])?;
        serde_json::from_value(json(&reply)?)
            .map_err(|error| Error::Unexpected(format!("the changes reply: {error}")))
    }

    /// `POST /v1/x/databases`: one action of the databases extension (`list`, `create`, `grant`,
    /// `write_status`, and so on). `request` and the reply are the JSON of
    /// `contracts/snapshots/lastdb-app-api.openapi.json`.
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn databases(&self, request: &Value) -> Result<Value> {
        self.databases_with_idempotency_key(request, None)
    }

    /// [`Client::databases`] with an optional `Idempotency-Key` header (used by `action: "create"`
    /// and `action: "grant"`).
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn databases_with_idempotency_key(
        &self,
        request: &Value,
        idempotency_key: Option<&str>,
    ) -> Result<Value> {
        let headers: Vec<(&str, String)> = idempotency_key
            .map(|key| ("Idempotency-Key", key.to_owned()))
            .into_iter()
            .collect();
        json(&self.app_call("/v1/x/databases", request, &headers)?)
    }

    /// The schemas the node holds in the default database: the `schemas` action of
    /// `POST /v1/x/databases`, the app-socket twin of `GET /api/schemas`. It needs no owner socket.
    /// The entries are those of `listSchemas()` in `@lastdb/app-sdk`.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or a reply with no `schemas` list.
    pub fn list_schemas(&self) -> Result<Vec<LoadedSchema>> {
        self.schema_list(&serde_json::json!({ "action": "schemas" }))
    }

    /// [`Client::list_schemas`] for the database `database` (an id or alias).
    ///
    /// # Errors
    /// As [`Client::list_schemas`]; an unknown database is `not_found`.
    pub fn list_schemas_in(&self, database: &str) -> Result<Vec<LoadedSchema>> {
        self.schema_list(&serde_json::json!({ "action": "schemas", "database": database }))
    }

    fn schema_list(&self, request: &Value) -> Result<Vec<LoadedSchema>> {
        LoadedSchema::parse_list(&self.databases(request)?)
    }

    pub(crate) fn app_call(
        &self,
        path: &str,
        body: &Value,
        extra: &[(&str, String)],
    ) -> Result<Response> {
        let payload = serde_json::to_vec(body)
            .map_err(|error| Error::Request(format!("the request body: {error}")))?;
        self.call("POST", path, Some(&payload), extra)
    }

    /// One request. 200 and 202 are answers; any other status is the node's refusal.
    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        extra: &[(&str, String)],
    ) -> Result<Response> {
        if self.timeout.is_zero() {
            return Err(Error::Request("timeout must be greater than zero".into()));
        }
        let mut headers: Vec<(&str, String)> = vec![("X-LastDB-Client", self.client_name.clone())];
        let app_header = match &self.app {
            AppHeader::Explicit(app) => app.as_deref(),
            AppHeader::Inherited(Some(app)) => Some(app.as_str()),
            AppHeader::Inherited(None) => (is_shared_app_socket_path(&self.socket)
                && !self.client_name.is_empty())
            .then_some(self.client_name.as_str()),
        };
        if let Some(app) = app_header {
            headers.push(("X-LastDB-App", app.to_owned()));
        }
        headers.extend(extra.iter().cloned());
        let request = Request {
            method,
            path,
            headers: &headers,
            body,
        };
        let reply = http::send(&self.socket, self.timeout, &request)?;
        if reply.status == 200 || reply.status == 202 {
            return Ok(reply);
        }
        Err(refusal(&reply))
    }
}

fn env_app_id() -> Option<String> {
    ["LASTDB_APP", "LASTDB_APP_ID"].into_iter().find_map(|key| {
        env::var(key)
            .ok()
            .map(|val| val.trim().to_owned())
            .filter(|val| !val.is_empty())
    })
}

pub(crate) fn json(reply: &Response) -> Result<Value> {
    let st = reply.status;
    serde_json::from_slice(&reply.body)
        .map_err(|err| Error::Unexpected(format!("the reply (HTTP {st}) is not JSON: {err}")))
}

/// The refusal in a non-200 reply: `{ "error": { "code", "message", "index", "reason" } }`. A
/// reply that is not that shape (plain text) keeps its first 300 characters as the message.
fn refusal(reply: &Response) -> Error {
    let parsed = serde_json::from_slice::<Value>(&reply.body).unwrap_or(Value::Null);
    let err_obj = parsed.get("error").unwrap_or(&Value::Null);
    let mut api = api_error(reply.status, err_obj, reply.retry_after);
    let text = String::from_utf8_lossy(&reply.body);
    if parsed.get("error").is_none() && !text.trim().is_empty() {
        api.message = text.chars().take(300).collect();
    }
    api.into()
}

/// An `Error` object of `contracts/snapshots/lastdb-app-api.openapi.json`. A 503 with no code is `busy`.
pub(crate) fn api_error(status: u16, error: &Value, retry_after: Option<u64>) -> ApiError {
    let text = |name: &str| error.get(name).and_then(Value::as_str).map(str::to_owned);
    let default_code = || if status == 503 { "busy" } else { "" }.to_owned();
    ApiError {
        status,
        code: text("code").unwrap_or_else(default_code),
        message: text("message")
            .unwrap_or_else(|| format!("app API request returned status {status}")),
        index: error
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|index| usize::try_from(index).ok()),
        reason: text("reason"),
        retry_after,
    }
}
