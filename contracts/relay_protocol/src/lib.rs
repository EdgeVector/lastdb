//! The LastDB relay protocol: the one definition of every relay route, request header, request
//! body, answer body and error. No I/O.
//!
//! The node's relay client, the reference relay and the LastDB Cloud relay (through its `fold/`
//! submodule) all send and parse only these types, so a route or field that is not here cannot be
//! sent or answered. `contracts/snapshots/lastdb-cloud-relay.openapi.json` is generated from them
//! (`cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`), and CI refuses a
//! committed file that differs. The behavior behind the
//! shapes (what a relay stores, trims, drops and charges) is in `docs/designs/relay-protocol.md`.
//! The cleanup rules of that behavior, what a `log.trim` and a `blob.drop` may delete, are the
//! functions of [`trim_permits`], [`trim_stop`], [`trim_keeps_creation`] and
//! [`BlobDropRequest::check`]: every relay calls them, so no relay keeps a copy of the rules.
//!
//! # The rule
//!
//! [`PROTOCOL`] is the one version of this contract, and it names the path prefix
//! (`/relay/v5/`). A request object refuses unknown fields; an answer, a stored row and a
//! segment reference read tolerantly: a reader ignores a field it does not know, and skips a
//! `log.read` item of a kind it does not know. So the contract only grows: a later relay may add
//! a field to an answer, and an older node reads on (decision
//! `decision-2026-12-14-lastdb-freeze-once-additive-only-tolerant-readers`). A relay answers a
//! request that names another protocol with 426 `upgrade_required`. The protocols before the
//! unified protocol (1 to 4) are gone from this crate.
//!
//! # Frames
//!
//! A signed change travels and is stored as its exact frame (`contracts/mutation_log`). In a
//! JSON request or answer an entry is one string, the frame in base64url without padding
//! (`mutation_log::SignedEntry`); reading it verifies the signature over the bytes as received.
//! A log segment is a blob of frames, each after its length ([`encode_segment`]). A relay never
//! rebuilds the bytes of an entry.
//!
//! # The request signature
//!
//! A request is signed by the Unified signing rule under the label [`REQUEST_LABEL`]:
//! `Ed25519(signer, "cloud.request" ‖ 0x00 ‖ message)`, with the message of
//! [`signed_message`]. The message names the host the request is sent to ([`request_host`]),
//! so a request signed for one relay (DEV) does not verify at another (PROD). The protocol
//! number is not in the signed bytes. Nothing stored is signed with this label.

mod account;
mod auth;
mod blob;
mod caps;
mod cleanup;
pub mod discovery;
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
pub mod snapshot_cleanup;
pub mod snapshot_files;
mod stored;
mod validate;

pub use account::*;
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
pub use stored::*;

/// The relay protocol version, written once. [`PROTOCOL`], [`PROTOCOL_VERSION`], [`PREFIX`] and
/// every route path expand it, so the path version and the contract version cannot differ
/// (`scripts/ci/route_versions.py`).
#[doc(hidden)]
#[macro_export]
macro_rules! relay_protocol_version {
    () => {
        5
    };
}

/// The relay path of `$rest` under the protocol prefix, as a literal: `relay_path!("log/read")`
/// is `"/relay/v5/log/read"` while the protocol is 5.
#[doc(hidden)]
#[macro_export]
macro_rules! relay_path {
    ($rest:literal) => {
        concat!("/relay/v", $crate::relay_protocol_version!(), "/", $rest)
    };
}

/// The protocol version every request names in [`headers::PROTOCOL`]. It is the one version of
/// this contract: there is no revision within a protocol, and a relay announces none.
pub const PROTOCOL: &str = concat!(relay_protocol_version!());

/// [`PROTOCOL`] as a number.
pub const PROTOCOL_VERSION: u32 = relay_protocol_version!();

/// The path prefix of every route of this protocol, `/relay/v<PROTOCOL>/`.
pub const PREFIX: &str = concat!("/relay/v", relay_protocol_version!(), "/");

/// HTTP status of a successful relay JSON call across the supported protocols.
pub const SUCCESS_STATUS: u16 = 200;

/// The request headers. Every request carries all of them: the relay checks the signature over
/// [`signed_message`] before it reads the body.
pub mod headers {
    /// The protocol version, [`crate::PROTOCOL`]. Another value is answered 426.
    pub const PROTOCOL: &str = "X-LastDB-Relay-Protocol";
    /// The signer: the caller's Ed25519 public key, 64 lowercase hex.
    pub const SIGNER: &str = "X-LastDB-Signer";
    /// The database the request is about, 64 lowercase hex. It must equal the body's
    /// `database_id`.
    pub const DATABASE_ID: &str = "X-LastDB-Database-Id";
    /// Unix seconds when the request was signed (the relay allows 60 seconds either way).
    pub const ISSUED_AT_SECS: &str = "X-LastDB-Issued-At";
    /// 32 random bytes, 64 lowercase hex. The relay refuses a nonce it has seen, and consumes the
    /// nonce of a request it refuses, so a retry is signed again.
    pub const NONCE: &str = "X-LastDB-Nonce";
    /// Ed25519 signature of [`crate::signed_message`] by the signer, base64url without padding.
    pub const SIGNATURE: &str = "X-LastDB-Signature";
    /// Optional signed attachment path hash on both stages of a named file upload.
    pub const FILE_NAME: &str = "X-LastDB-File-Name";
}

/// The `User-Agent` a LastDB node sends on every relay request: `lastdb/<build version>`. It is
/// not signed and grants nothing; a relay logs it with each refusal and failure, so a failure in
/// production names the version that sent it. A relay reduces it before logging (at most 80
/// characters of ASCII letters, digits, `/ . - + _ ( ) ;` and spaces).
#[must_use]
pub fn user_agent(build_version: &str) -> String {
    format!("lastdb/{build_version}")
}

/// The label a request signature is made under, by the Unified signing rule.
pub const REQUEST_LABEL: &str = "cloud.request";
/// The message of a request. Its signature covers `"cloud.request" ‖ 0x00 ‖ message`:
/// `POST\n<host>\n<path>\n<signer>\n<database_id>\n<body_sha256 hex>\n<issued_at_secs>\n<nonce>`.
/// `host` is lowercase ([`request_host`]).
#[must_use]
pub fn signed_message(
    host: &str,
    path: &str,
    signer: &str,
    database_id: &str,
    body_sha256_hex: &str,
    issued_at_secs: &str,
    nonce: &str,
) -> String {
    auth::message_for(
        &host.to_ascii_lowercase(),
        path,
        [signer, database_id, body_sha256_hex, issued_at_secs, nonce],
    )
}

/// Every relay route. Each is `POST` with a JSON body and a JSON answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Route {
    AccountDatabases,
    /// Store signed entries, or one log segment, on the caller's stream.
    LogAppend,
    /// Read one signer's entries.
    LogRead,
    /// List one signer's streams and how far each reaches.
    LogStreams,
    /// Drop what a snapshot entry covers (owner only).
    LogTrim,
    /// Begin or commit the upload of one blob.
    BlobPut,
    /// Get a presigned download of one blob.
    BlobGet,
    /// List the committed blobs of a database.
    BlobList,
    /// Drop named blobs (owner only).
    BlobDrop,
    /// Erase a personal database with no tombstone (owner only).
    DatabaseReset,
    /// One version for each of up to 64 databases the caller reads.
    LogChanged,
}

impl Route {
    /// Every route, in the order the OpenAPI document lists them.
    pub const ALL: [Self; 11] = [
        Self::AccountDatabases,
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
            Self::AccountDatabases => relay_path!("account/databases"),
            Self::LogAppend => relay_path!("log/append"),
            Self::LogRead => relay_path!("log/read"),
            Self::LogStreams => relay_path!("log/streams"),
            Self::LogTrim => relay_path!("log/trim"),
            Self::BlobPut => relay_path!("blob/put"),
            Self::BlobGet => relay_path!("blob/get"),
            Self::BlobList => relay_path!("blob/list"),
            Self::BlobDrop => relay_path!("blob/drop"),
            Self::DatabaseReset => relay_path!("database/reset"),
            Self::LogChanged => relay_path!("log/changed"),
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
            Self::AccountDatabases | Self::DatabaseReset => &[400, 401, 403, 409, 426, 429, 500],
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
    (@database_id LogAppend, $req:ident) => { $req.database_id() };
    (@database_id $route:ident, $req:ident) => { &$req.database_id };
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
                endpoint!(@database_id $route, request)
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
    LogRead, LogRead, "logRead", "Read one signer's entries.",
    LogReadRequest, LogReadAnswer
);
endpoint!(
    /// `log.streams`.
    LogStreams, LogStreams, "logStreams", "List stream heads by signer and stream.",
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
    "Drop what a snapshot entry covers (owner only).",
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
    BlobDrop, BlobDrop, "blobDrop", "Drop named blobs (owner only).",
    BlobDropRequest, BlobDropAnswer
);
endpoint!(
    /// `database.reset`.
    DatabaseReset, DatabaseReset, "databaseReset",
    "Erase a personal database with no tombstone (owner only).",
    DatabaseResetRequest, DatabaseResetAnswer
);

endpoint!(
    /// Signed owner directory and retirement requests.
    AccountDatabases, AccountDatabases, "accountDatabases",
    "List or manage the signing account's cloud databases.",
    AccountDatabasesRequest, AccountDatabasesAnswer
);

/// Every relay route, in the order the OpenAPI document lists them.
pub const ROUTES: &[RouteInfo] = &[
    AccountDatabases::INFO,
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
