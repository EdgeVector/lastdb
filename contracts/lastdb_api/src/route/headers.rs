//! The request headers a route reads, and where a client takes each value from.

use crate::limits::headers::{
    IDEMPOTENCY_KEY, X_LASTDB_APP, X_LASTDB_CLIENT, X_LASTDB_CONSUMER_PID, X_LASTDB_LAUNCHER_DIR,
    X_LASTDB_REGISTER_ONLY,
};

/// Where a client takes the value of a request header from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeaderSource {
    /// The client's own label.
    ClientName,
    /// The app id the client acts as (see [`crate::limits::sockets::SOCKET_RULE`]).
    AppId,
    /// The id of the calling process.
    ProcessId,
    /// The caller passes the value with the one call.
    Caller,
}

impl HeaderSource {
    /// The name the OpenAPI documents use (`x-lastdb-header-source`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClientName => "client_name",
            Self::AppId => "app_id",
            Self::ProcessId => "process_id",
            Self::Caller => "caller",
        }
    }
}

/// One request header a route reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouteHeader {
    pub name: &'static str,
    /// The node refuses the request without it.
    pub required: bool,
    pub source: HeaderSource,
}

/// `X-LastDB-Client`, read by every route for `GET /api/v1/ops`.
pub const CLIENT_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_CLIENT,
    required: false,
    source: HeaderSource::ClientName,
};

/// `X-LastDB-App`. The app socket requires it on every route (the `app` security scheme);
/// a bound capability socket and the owner socket do not.
pub const APP_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_APP,
    required: false,
    source: HeaderSource::AppId,
};

/// `Idempotency-Key`, a retry key the caller chooses.
pub const IDEMPOTENCY_HEADER: RouteHeader = RouteHeader {
    name: IDEMPOTENCY_KEY,
    required: false,
    source: HeaderSource::Caller,
};

/// `X-LastDB-Consumer-Pid`, the process that keeps a bound socket alive.
pub const CONSUMER_PID_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_CONSUMER_PID,
    required: false,
    source: HeaderSource::ProcessId,
};

/// `X-LastDB-Launcher-Dir`, the launcher directory an app bind registers.
pub const LAUNCHER_DIR_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_LAUNCHER_DIR,
    required: false,
    source: HeaderSource::Caller,
};

/// `X-LastDB-Register-Only`: `1` registers the launcher directory without binding.
pub const REGISTER_ONLY_HEADER: RouteHeader = RouteHeader {
    name: X_LASTDB_REGISTER_ONLY,
    required: false,
    source: HeaderSource::Caller,
};
