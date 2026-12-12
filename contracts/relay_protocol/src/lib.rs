//! The LastDB relay protocol: the one definition of every relay route, request header, request
//! body, answer body and error. No I/O.
//!
//! The node's relay client, the reference relay and the LastDB Cloud relay (through its `fold/`
//! submodule) all send and parse only these types, so a route or field that is not here cannot be
//! sent or answered. `contracts/snapshots/lastdb-cloud-relay.openapi.json` is generated from them
//! (`cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`), and CI refuses a
//! committed file that differs and any breaking change under `/relay/v1/`. The behavior behind the
//! shapes (what a relay stores, trims, drops and charges) is in `docs/designs/relay-protocol.md`.
//! The cleanup rules of that behavior, what a `log.trim` and a `blob.drop` may delete, are the
//! functions of [`trim_permits`], [`trim_stop`], [`trim_keeps_birth`] and
//! [`BlobDropRequest::check`]: every relay calls them, so no relay keeps a copy of the rules.
//!
//! # The rule
//!
//! Within protocol 1 a change may only add: a route, an optional request field, or an answer field.
//! It may not remove or rename a route or field, change a type, make an optional request field
//! required, narrow the values a field accepts, or change what an existing field means. Every
//! request and answer object refuses unknown fields. Each change raises [`REVISION`], which a
//! relay announces on every answer. A node speaks only the current revision and keeps no path for
//! an older relay. A breaking change is protocol 2, under `/relay/v2/`.
//!
//! Signed log entries are defined in `contracts/mutation_log` (`mutation_log::SignedEntry`) and
//! included in the generated OpenAPI document under feature `schema`. There is no `lease` kind:
//! `mutation_log` does not decode one, so a relay that decodes entries refuses it.

mod auth;
mod blob;
mod caps;
mod cleanup;
mod error;
mod fields;
mod log;
mod manifest;
#[cfg(feature = "schema")]
pub mod openapi;
#[cfg(feature = "presigned")]
pub mod presigned;
mod reset;
mod segment;
mod validate;

pub use auth::*;
pub use blob::*;
pub use caps::*;
pub use cleanup::*;
pub use error::*;
pub use fields::*;
pub use log::*;
pub use manifest::*;
pub use reset::*;
pub use segment::*;

/// The protocol version every request names in [`headers::PROTOCOL`].
pub const PROTOCOL: &str = "1";

/// The contract revision within [`PROTOCOL`]. No check reads it: the gate holds the contract
/// to [`PROTOCOL`] (what exists never changes within one protocol). A relay names the
/// revision it serves on every answer in [`answer_headers::REVISION`] as [`revision`]. A node speaks only this revision and does not
/// negotiate: every route and field of the contract is used against every relay.
pub const REVISION: u32 = 13;

/// The revision as a relay announces it and the OpenAPI document names it:
/// `<PROTOCOL>.<REVISION>`, for example `1.1`.
#[must_use]
pub fn revision() -> String {
    format!("{PROTOCOL}.{REVISION}")
}

/// The revision a relay announced, from the value of [`answer_headers::REVISION`]. `None` when the
/// value is not `<PROTOCOL>.<n>`: another protocol, or not a revision at all.
#[must_use]
pub fn parse_revision(value: &str) -> Option<u32> {
    let (protocol, revision) = value.trim().split_once('.')?;
    if protocol != PROTOCOL || revision.is_empty() || !revision.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    revision.parse().ok()
}

/// The answer headers. A relay sends them on every answer of a route, a refusal included.
pub mod answer_headers {
    /// The contract revision the relay serves, as [`crate::revision`] writes it.
    pub const REVISION: &str = "X-LastDB-Relay-Revision";
}

/// The request headers. Every request carries all of them: the relay checks the signature over
/// [`signed_message`] before it reads the body.
pub mod headers {
    /// The protocol version, [`crate::PROTOCOL`]. Another value is answered 426.
    pub const PROTOCOL: &str = "X-LastDB-Relay-Protocol";
    /// The caller's Ed25519 public key, 64 lowercase hex.
    pub const NODE_KEY: &str = "X-LastDB-Node-Key";
    /// The database the request is about, 64 lowercase hex. It must equal the body's
    /// `database_id`.
    pub const DATABASE_ID: &str = "X-LastDB-Database-Id";
    /// The caller's device stream, 64 lowercase hex. Not part of the signature or the grant gate.
    pub const DEVICE_ID: &str = "X-LastDB-Device-Id";
    /// Unix seconds when the request was signed (the relay allows 60 seconds either way).
    pub const ISSUED_AT: &str = "X-LastDB-Issued-At";
    /// 32 random bytes, 64 lowercase hex. The relay refuses a nonce it has seen, and consumes the
    /// nonce of a request it refuses, so a retry is signed again.
    pub const NONCE: &str = "X-LastDB-Nonce";
    /// Ed25519 signature of [`crate::signed_message`] by the node key, base64url without padding.
    pub const SIGNATURE: &str = "X-LastDB-Signature";
}

/// The `User-Agent` a LastDB node sends on every relay request: `lastdb/<build version>`. It is
/// not signed and grants nothing; a relay logs it with each refusal and failure, so a failure in
/// production names the version that sent it. A relay reduces it before logging (at most 80
/// characters of ASCII letters, digits, `/ . - + _ ( ) ;` and spaces).
#[must_use]
pub fn user_agent(build_version: &str) -> String {
    format!("lastdb/{build_version}")
}

/// The bytes a request signature covers:
/// `POST\n<path>\n<protocol>\n<node_key>\n<database_id>\n<body_sha256 hex>\n<issued_at>\n<nonce>`.
#[must_use]
pub fn signed_message(
    path: &str,
    node_key: &str,
    database_id: &str,
    body_sha256_hex: &str,
    issued_at: &str,
    nonce: &str,
) -> String {
    format!("POST\n{path}\n{PROTOCOL}\n{node_key}\n{database_id}\n{body_sha256_hex}\n{issued_at}\n{nonce}")
}

/// Every relay route. Each is `POST` with a JSON body and a JSON answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Route {
    /// Store signed entries, or one log segment, on the caller's stream.
    LogAppend,
    /// Read one writer's entries.
    LogRead,
    /// List one writer's device streams and how far each reaches.
    LogStreams,
    /// Drop what a snapshot entry covers (publisher only).
    LogTrim,
    /// Begin or commit the upload of one blob.
    BlobPut,
    /// Get a presigned download of one blob.
    BlobGet,
    /// List the committed blobs of a database.
    BlobList,
    /// Drop named blobs (publisher only).
    BlobDrop,
    /// Erase a personal database with no tombstone (publisher only).
    DatabaseReset,
    /// One version for each of up to 64 databases the caller reads.
    LogChanged,
}

impl Route {
    /// Every route, in the order the OpenAPI document lists them.
    pub const ALL: [Self; 10] = [
        Self::LogAppend,
        Self::LogRead,
        Self::LogStreams,
        Self::LogTrim,
        Self::BlobPut,
        Self::BlobGet,
        Self::BlobList,
        Self::BlobDrop,
        Self::DatabaseReset,
        Self::LogChanged,
    ];

    /// The path, which is also the path the signature covers.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::LogAppend => "/relay/v1/log/append",
            Self::LogRead => "/relay/v1/log/read",
            Self::LogStreams => "/relay/v1/log/streams",
            Self::LogTrim => "/relay/v1/log/trim",
            Self::BlobPut => "/relay/v1/blob/put",
            Self::BlobGet => "/relay/v1/blob/get",
            Self::BlobList => "/relay/v1/blob/list",
            Self::BlobDrop => "/relay/v1/blob/drop",
            Self::DatabaseReset => "/relay/v1/database/reset",
            Self::LogChanged => "/relay/v1/log/changed",
        }
    }

    /// The route for a path, if it is one.
    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|route| route.path() == path)
    }

    /// The error statuses this route answers, beside 200. Each carries an [`ErrorAnswer`].
    #[must_use]
    pub const fn error_statuses(self) -> &'static [u16] {
        match self {
            Self::LogAppend | Self::BlobPut | Self::BlobDrop => {
                &[400, 401, 403, 404, 409, 426, 429, 500]
            }
            Self::LogRead => &[400, 401, 403, 404, 410, 426, 429, 500],
            Self::LogStreams | Self::BlobList | Self::LogChanged => &[400, 401, 403, 426, 429, 500],
            Self::LogTrim | Self::BlobGet => &[400, 401, 403, 404, 426, 429, 500],
            Self::DatabaseReset => &[400, 401, 403, 409, 426, 429, 500],
        }
    }
}

/// The facts of one route as data. OpenAPI builds `paths` from [`ROUTES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteInfo {
    pub route: Route,
    pub operation_id: &'static str,
    pub summary: &'static str,
    /// Schema name of the request body.
    pub request: &'static str,
    /// Schema name of the 200 answer body.
    pub answer: &'static str,
}

/// A route with its request and answer types. A client sends `Request` to `ROUTE` and parses the
/// 200 answer as `Answer`; a relay parses `Request` and answers `Answer`.
pub trait Endpoint {
    /// The route.
    const ROUTE: Route;
    /// The facts of this route as data.
    const INFO: RouteInfo;
    /// The request body.
    type Request: serde::Serialize + serde::de::DeserializeOwned;
    /// The 200 answer body.
    type Answer: serde::Serialize + serde::de::DeserializeOwned;
    /// The database the request names, which the [`headers::DATABASE_ID`] header must repeat.
    fn database_id(request: &Self::Request) -> &str;
}

macro_rules! endpoint {
    ($(#[$doc:meta])* $name:ident, $route:ident, $id:literal, $summary:literal, $request:ty, $answer:ty) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        pub struct $name;

        impl Endpoint for $name {
            const ROUTE: Route = Route::$route;
            const INFO: RouteInfo = RouteInfo {
                route: Route::$route,
                operation_id: $id,
                summary: $summary,
                request: stringify!($request),
                answer: stringify!($answer),
            };
            type Request = $request;
            type Answer = $answer;
            fn database_id(request: &Self::Request) -> &str {
                &request.database_id
            }
        }
    };
}

endpoint!(
    /// `log.append`.
    LogAppend, LogAppend, "logAppend",
    "Store signed entries, or one log segment, on the caller's stream.",
    LogAppendRequest, LogAppendAnswer
);
endpoint!(
    /// `log.read`.
    LogRead, LogRead, "logRead", "Read one writer's entries.",
    LogReadRequest, LogReadAnswer
);
endpoint!(
    /// `log.streams`.
    LogStreams, LogStreams, "logStreams", "List stream heads by writer and device.",
    LogStreamsRequest, LogStreamsAnswer
);
endpoint!(
    /// `log.changed`.
    LogChanged, LogChanged, "logChanged",
    "One version for each of up to 64 databases the caller reads.",
    LogChangedRequest, LogChangedAnswer
);
endpoint!(
    /// `log.trim`.
    LogTrim, LogTrim, "logTrim",
    "Drop what a snapshot entry covers (publisher only).",
    LogTrimRequest, LogTrimAnswer
);
endpoint!(
    /// `blob.put`.
    BlobPut, BlobPut, "blobPut", "Begin or commit the upload of one blob.",
    BlobPutRequest, BlobPutAnswer
);
endpoint!(
    /// `blob.get`.
    BlobGet, BlobGet, "blobGet", "Get a presigned download of one blob.",
    BlobGetRequest, BlobGetAnswer
);
endpoint!(
    /// `blob.list`.
    BlobList, BlobList, "blobList", "List the committed blobs of a database.",
    BlobListRequest, BlobListAnswer
);
endpoint!(
    /// `blob.drop`.
    BlobDrop, BlobDrop, "blobDrop", "Drop named blobs (publisher only).",
    BlobDropRequest, BlobDropAnswer
);
endpoint!(
    /// `database.reset`.
    DatabaseReset, DatabaseReset, "databaseReset",
    "Erase a personal database with no tombstone (publisher only).",
    DatabaseResetRequest, DatabaseResetAnswer
);

/// Every relay route, in the order the OpenAPI document lists them.
pub const ROUTES: &[RouteInfo] = &[
    LogAppend::INFO,
    LogRead::INFO,
    LogStreams::INFO,
    LogTrim::INFO,
    BlobPut::INFO,
    BlobGet::INFO,
    BlobList::INFO,
    BlobDrop::INFO,
    DatabaseReset::INFO,
    LogChanged::INFO,
];

/// `skip_serializing_if` helper for answer flags that are only written when set.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_false(value: &bool) -> bool {
    !*value
}
