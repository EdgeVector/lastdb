//! The client: one blocking call for each app API call. Every call goes through a route marker
//! of [`lastdb_api::route`], so the method, the path, the request type and the reply type come
//! from the contract.

use std::env;
use std::path::{Path, PathBuf};
use std::time::Duration;

use lastdb_api::limits::headers::{
    IDEMPOTENCY_KEY, X_LASTDB_APP, X_LASTDB_CLIENT, X_LASTDB_CONSUMER_PID,
};
use lastdb_api::limits::{MAX_MUTATIONS, READS_PER_REQUEST};
use lastdb_api::route::{AppBindRoute, ChangesRoute, ReadRoute, VersionRoute, WriteRoute};
use lastdb_api::{
    AppBindExtensionReply, AppBindExtensionRequest, ChangesReply, ChangesRequest, ErrorEnvelope,
    ReadItem, ReadRequest, ReadResult, Route, VersionReply, WriteItem, WriteReply, WriteRequest,
    API_VERSION,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::discover::{self, is_shared_app_socket_path};
use crate::error::{ApiError, Error, Result};
use crate::http::{self, Request, Response};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// The launcher sets it for an app process (`LaunchEnvironment::lastdb_app`).
const APP_ENV: &str = "LASTDB_APP";

#[derive(Debug, Clone)]
enum AppHeader {
    Inherited(Option<String>),
    Explicit(Option<String>),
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
    /// When `LASTDB_APP` is set, each request also sends `X-LastDB-App`.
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
    /// `LASTDB_APP` and the `apps.sock` `client_name` rule.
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

    /// `GET /api/version` ([`VersionRoute`]), served on `owner.sock` and on bound per-app
    /// capability sockets, though not on the shared `apps.sock`.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or a reply that is not a [`VersionReply`].
    pub fn version(&self) -> Result<VersionReply> {
        let reply = self.exchange::<VersionRoute>(None, &[])?;
        parse(&reply, "the version reply")
    }

    /// [`Client::version`], and [`Error::VersionMismatch`] when the node's `api_version` is not
    /// [`API_VERSION`], the one this client is built against.
    ///
    /// # Errors
    /// [`Error::VersionMismatch`], or what [`Client::version`] returns.
    pub fn check_version(&self) -> Result<VersionReply> {
        let version = self.version()?;
        if version.api_version != API_VERSION {
            return Err(Error::VersionMismatch {
                client: API_VERSION,
                node: version.api_version,
                build: version.build,
            });
        }
        Ok(version)
    }

    /// `POST /v1/read` ([`ReadRoute`]): one result for each read, in order. At most
    /// `READS_PER_REQUEST` reads. A read that fails is a [`ReadResult::Error`]; the others in
    /// the list are good.
    ///
    /// # Errors
    /// [`Error::Request`] for an empty list or more than 64 reads; a transport failure or a
    /// refusal of the whole list.
    pub fn read(&self, reads: &[ReadItem]) -> Result<Vec<ReadResult>> {
        if reads.is_empty() || reads.len() > READS_PER_REQUEST {
            return Err(Error::Request(format!(
                "a read list holds 1 to {READS_PER_REQUEST} reads, not {}",
                reads.len()
            )));
        }
        let request = ReadRequest {
            reads: reads.to_vec(),
        };
        let (_, reply) = self.call::<ReadRoute>(&request, &[])?;
        if reply.results.len() != reads.len() {
            return Err(Error::Unexpected(format!(
                "the read reply holds {} results for {} reads",
                reply.results.len(),
                reads.len()
            )));
        }
        Ok(reply.results)
    }

    /// `POST /v1/write` ([`WriteRoute`]): the list commits all or nothing. `idempotency_key`, a
    /// lowercase UUID, names a proposal: a retry with the same key and body finds the one
    /// already signed. HTTP 200 is [`WriteReply::Applied`] with one revision for each mutation;
    /// HTTP 202 is [`WriteReply::Pending`].
    ///
    /// # Errors
    /// [`Error::Request`] for an empty or over-limit list; [`Error::Conflict`] when a condition did
    /// not hold (`reason` `exists`, `absent` or `revision`, and the `index` of the mutation); other
    /// refusals as [`Error::Api`].
    pub fn write(
        &self,
        mutations: &[WriteItem],
        idempotency_key: Option<&str>,
    ) -> Result<WriteReply> {
        if mutations.is_empty() || mutations.len() > MAX_MUTATIONS {
            return Err(Error::Request(format!(
                "a write list holds 1 to {MAX_MUTATIONS} mutations, not {}",
                mutations.len()
            )));
        }
        let headers: Vec<(&str, String)> = idempotency_key
            .map(|key| (IDEMPOTENCY_KEY, key.to_owned()))
            .into_iter()
            .collect();
        let request = WriteRequest {
            mutations: mutations.to_vec(),
        };
        let (status, reply) = self.call::<WriteRoute>(&request, &headers)?;
        let expected = match &reply {
            WriteReply::Applied(applied) => {
                status == 200 && applied.revisions.len() == mutations.len()
            }
            WriteReply::Pending(_) => status == 202,
        };
        if !expected {
            return Err(Error::Unexpected(format!(
                "write answered HTTP {status} with {reply:?} for {} mutations",
                mutations.len()
            )));
        }
        Ok(reply)
    }

    /// `POST /v1/x/app_bind` ([`AppBindRoute`]): bind a capability socket for a registered app.
    ///
    /// Sends `X-LastDB-Consumer-Pid` so `lastdbd` retains the bound socket while this process
    /// remains alive. When connecting to the returned child socket from a process with
    /// `LASTDB_APP` set, call [`Client::with_app_id`] with the child app id or `""`.
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn app_bind(&self, request: &AppBindExtensionRequest) -> Result<AppBindExtensionReply> {
        let headers = [(X_LASTDB_CONSUMER_PID, std::process::id().to_string())];
        Ok(self.call::<AppBindRoute>(request, &headers)?.1)
    }

    /// `POST /v1/x/changes` ([`ChangesRoute`]): the changed record keys after a saved position.
    ///
    /// # Errors
    /// A transport failure or the node's refusal.
    pub fn changes(&self, request: &ChangesRequest) -> Result<ChangesReply> {
        Ok(self.call::<ChangesRoute>(request, &[])?.1)
    }

    /// One call of the route `R` with its request type; the reply is its reply type.
    pub(crate) fn call<R>(
        &self,
        request: &R::Request,
        extra: &[(&str, String)],
    ) -> Result<(u16, R::Reply)>
    where
        R: Route,
        R::Request: Serialize,
        R::Reply: DeserializeOwned,
    {
        let reply = self.exchange::<R>(Some(body(request)?), extra)?;
        let parsed = parse(&reply, R::INFO.operation_id)?;
        Ok((reply.status, parsed))
    }

    /// One call of the route `R` (`/v1/x/databases` or `/v1/x/mailbox`) with one action of its
    /// request union; the reply is the reply type of that action.
    pub(crate) fn call_action<R, A>(
        &self,
        request: &A,
        extra: &[(&str, String)],
    ) -> Result<A::Reply>
    where
        R: Route,
        A: lastdb_api::ActionRequest + Serialize,
        A::Reply: DeserializeOwned,
    {
        let reply = self.exchange::<R>(Some(body(request)?), extra)?;
        parse(&reply, A::ACTION)
    }

    /// Send one request to the method and path of `R`. Any 2xx status is an answer; any other
    /// status is the node's refusal, an [`ErrorEnvelope`].
    fn exchange<R: Route>(
        &self,
        body: Option<Vec<u8>>,
        extra: &[(&str, String)],
    ) -> Result<Response> {
        if self.timeout.is_zero() {
            return Err(Error::Request("timeout must be greater than zero".into()));
        }
        let mut headers: Vec<(&str, String)> = vec![(X_LASTDB_CLIENT, self.client_name.clone())];
        let app_header = match &self.app {
            AppHeader::Explicit(app) => app.as_deref(),
            AppHeader::Inherited(Some(app)) => Some(app.as_str()),
            AppHeader::Inherited(None) => (is_shared_app_socket_path(&self.socket)
                && !self.client_name.is_empty())
            .then_some(self.client_name.as_str()),
        };
        if let Some(app) = app_header {
            headers.push((X_LASTDB_APP, app.to_owned()));
        }
        headers.extend(extra.iter().cloned());
        let request = Request {
            method: R::METHOD.as_str(),
            path: R::PATH,
            headers: &headers,
            body: body.as_deref(),
        };
        let reply = http::send(&self.socket, self.timeout, &request)?;
        if (200..300).contains(&reply.status) {
            return Ok(reply);
        }
        Err(refusal(&reply))
    }
}

fn env_app_id() -> Option<String> {
    env::var(APP_ENV)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

fn body<T: Serialize>(request: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(request)
        .map_err(|error| Error::Request(format!("the request body: {error}")))
}

fn parse<T: DeserializeOwned>(reply: &Response, what: &str) -> Result<T> {
    serde_json::from_slice(&reply.body).map_err(|error| {
        Error::Unexpected(format!(
            "{what} (HTTP {}) is not the contract type: {error}: {}",
            reply.status,
            snippet(&reply.body)
        ))
    })
}

fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(body).chars().take(300).collect()
}

/// The refusal in a non-2xx reply: an [`ErrorEnvelope`]. A body of any other shape is
/// [`Error::Unexpected`].
fn refusal(reply: &Response) -> Error {
    match serde_json::from_slice::<ErrorEnvelope>(&reply.body) {
        Ok(envelope) => ApiError {
            status: reply.status,
            error: envelope.error,
            retry_after: reply.retry_after,
        }
        .into(),
        Err(error) => Error::Unexpected(format!(
            "HTTP {} is not an ErrorEnvelope: {error}: {}",
            reply.status,
            snippet(&reply.body)
        )),
    }
}
