//! Every non-relay LastDB Cloud HTTP route, as types.
//!
//! Each route is one zero-sized marker that implements [`Route`]: its method, path, request
//! type and success reply type. [`ROUTES`] lists every route as plain data. The OpenAPI
//! generator builds `paths` from [`ROUTES`]; nothing else restates a path by hand.

#[macro_use]
mod macros;
mod table;

pub use table::*;

#[cfg(feature = "schema")]
pub(crate) use table::register_schemas;

/// HTTP method of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    Get,
    Post,
    Delete,
}

impl Method {
    /// The method as OpenAPI spells it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Post => "post",
            Self::Delete => "delete",
        }
    }
}

/// How a route authenticates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Auth {
    /// No credential.
    None,
    /// `Authorization: Bearer` account or developer API key.
    Bearer,
    /// The route answers with or without `Authorization: Bearer`. The route says what the
    /// credential adds.
    OptionalBearer,
}

/// How a route carries its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Body {
    /// A required JSON body of the request type.
    Json,
    /// No body. The request type is [`NoRequest`].
    None,
}

/// The request or reply type of a route that carries neither JSON request nor JSON reply.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct NoRequest;

/// Success or error body of one HTTP status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseBody {
    /// JSON body named by a component schema.
    Json(&'static str),
    /// Raw object bytes (`application/octet-stream`).
    Binary,
    /// Shared [`crate::error::CloudApiError`] envelope.
    Error,
    /// Status with no response body.
    Empty,
}

/// One HTTP response of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteResponse {
    /// HTTP status, as OpenAPI spells it.
    pub status: &'static str,
    /// One-line description.
    pub description: &'static str,
    pub body: ResponseBody,
}

/// A path parameter of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathParam {
    pub name: &'static str,
    pub description: &'static str,
    /// Optional JSON Schema pattern.
    pub pattern: Option<&'static str>,
}

/// The facts of one route as data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteInfo {
    pub method: Method,
    pub path: &'static str,
    pub operation_id: &'static str,
    pub summary: &'static str,
    pub auth: Auth,
    pub body: Body,
    /// Schema name of the request type; empty for [`Body::None`].
    pub request: &'static str,
    /// Schema name of the primary success reply; empty for binary replies.
    pub reply: &'static str,
    pub path_params: &'static [PathParam],
    pub responses: &'static [RouteResponse],
    /// Documented as contract-only: no LastDB Cloud service serves it yet.
    pub contract_only: bool,
    /// Served from the environment's `mailbox_origin`, not the API hosts.
    pub mailbox_origin: bool,
    /// Takes the `Idempotency-Key` request header ([`crate::auth::IDEMPOTENCY_KEY_HEADER`]).
    pub idempotent: bool,
}

/// One route: method, path, request type and success reply type.
pub trait Route {
    const METHOD: Method;
    const PATH: &'static str;
    const INFO: RouteInfo;
    type Request;
    type Reply;
}

pub(crate) const CHANNEL: PathParam = PathParam {
    name: "channel",
    description: "Release channel (stable | next)",
    pattern: None,
};
pub(crate) const NODE_CHANNEL: PathParam = PathParam {
    name: "channel",
    description: "Node release channel (stable | nightly)",
    pattern: None,
};
pub(crate) const API_VERSION: PathParam = PathParam {
    name: "api_version",
    description: "App API major version (e.g. 1)",
    pattern: None,
};
pub(crate) const APP_ID: PathParam = PathParam {
    name: "app_id",
    description: "Lowercase app identifier",
    pattern: None,
};
pub(crate) const PREFIX: PathParam = PathParam {
    name: "prefix",
    description: "32-character lowercase hex owner private list prefix",
    pattern: None,
};
pub(crate) const KEY_PREFIX: PathParam = PathParam {
    name: "prefix",
    description: "A developer API key prefix as listed: the key's leading characters and `...`",
    pattern: Some("^[A-Za-z0-9._~-]{4,64}$"),
};
pub(crate) const TARGET: PathParam = PathParam {
    name: "target",
    description: "Target triple (e.g. aarch64-apple-darwin)",
    pattern: None,
};
pub(crate) const ADDRESS: PathParam = PathParam {
    name: "address",
    description: "64 lowercase hex SHA-256 address",
    pattern: Some("^[0-9a-f]{64}$"),
};

/// Split the configured base from the channel-relative object key.
pub(crate) fn bundle_parts(template: &'static str) -> (&'static str, &'static str) {
    let offset = template
        .find("/{channel}")
        .expect("channel in signed bundle route");
    (&template[..offset], &template[offset + 1..])
}
