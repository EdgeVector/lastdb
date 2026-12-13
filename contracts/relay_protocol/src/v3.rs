//! Relay protocol 3 (`/relay/v3/`). Frozen.
//!
//! Protocol 3 is what LastDB releases made before protocol 4 speak. A relay serves it beside
//! protocol 4 until no released LastDB speaks it; then this module and its pinned document are
//! deleted, and nothing of protocol 4 changes. `v3/lastdb-cloud-relay-v3.openapi.json` records
//! protocol 3 as it was when protocol 4 began. The `relay-v3-pin-proof` CI job checks that this
//! module still produces that document. Types that protocol 3 must not inherit from protocol 4
//! live here.
//!
//! Protocol 3 differs from protocol 4 in its path and the protocol value covered by the request
//! signature. Its request and answer shapes are the original protocol 3 shapes.

use app_identity_crypto::SigningKey;
use serde::{Deserialize, Serialize};

use crate::{
    auth, Endpoint, ErrorAnswer, ErrorCode, LogAppendAnswer, LogReadRequest, Refusal,
    RequestHeaders, Route, RouteInfo, SignInput, VerifiedCaller,
};

/// The protocol version a protocol 3 request names.
pub const PROTOCOL: &str = "3";

/// The protocol version a protocol 3 `upgrade_required` answer names as the minimum.
pub const MINIMUM_PROTOCOL_VERSION: u32 = 3;

/// The path of `route` under protocol 3.
#[must_use]
pub const fn path(route: Route) -> &'static str {
    match route {
        Route::LogAppend => "/relay/v3/log/append",
        Route::LogRead => "/relay/v3/log/read",
        Route::LogStreams => "/relay/v3/log/streams",
        Route::LogTrim => "/relay/v3/log/trim",
        Route::BlobPut => "/relay/v3/blob/put",
        Route::BlobGet => "/relay/v3/blob/get",
        Route::BlobList => "/relay/v3/blob/list",
        Route::BlobDrop => "/relay/v3/blob/drop",
        Route::DatabaseReset => "/relay/v3/database/reset",
        Route::LogChanged => "/relay/v3/log/changed",
    }
}

/// The route a protocol 3 request path names, or `None`.
#[must_use]
pub fn route_from_path(request_path: &str) -> Option<Route> {
    Route::ALL
        .into_iter()
        .find(|route| path(*route) == request_path)
}

/// The message a protocol 3 request signature covers.
#[must_use]
pub fn signed_message(
    path: &str,
    node_key: &str,
    database_id: &str,
    body_sha256_hex: &str,
    issued_at: &str,
    nonce: &str,
) -> String {
    auth::message_for(
        PROTOCOL,
        path,
        [node_key, database_id, body_sha256_hex, issued_at, nonce],
    )
}

/// The headers of a protocol 3 request. `input.path` is a path of [`path`].
#[must_use]
pub fn sign_request_headers(
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 8] {
    auth::sign_for(PROTOCOL, key, input)
}

/// Verify the headers of a protocol 3 request.
///
/// # Errors
///
/// The refusal to answer with ([`error_answer`]). A request that names another protocol is
/// answered 426.
pub fn verify_request(
    hdrs: &RequestHeaders<'_>,
    path: &str,
    body: &[u8],
    now_secs: u64,
) -> Result<VerifiedCaller, Refusal> {
    auth::verify_for(PROTOCOL, hdrs, path, body, now_secs)
}

/// The error answer of a refusal under protocol 3: a 426 names [`MINIMUM_PROTOCOL_VERSION`].
#[must_use]
pub fn error_answer(refusal: Refusal) -> ErrorAnswer {
    let mut answer = ErrorAnswer::new(refusal.code, refusal.field);
    if refusal.code == ErrorCode::UpgradeRequired {
        answer.minimum_version = Some(MINIMUM_PROTOCOL_VERSION);
    }
    answer
}

/// The original protocol 3 body of `log.append`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogAppendRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// Signed entries, each a `mutation_log::SignedEntry`, in stream order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entries: Option<Vec<mutation_log::SignedEntry>>,
    /// A log segment: entries whose bytes the caller put on the relay as one blob.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<crate::SegmentAppend>,
}

impl LogAppendRequest {
    /// An append of inline entries.
    #[must_use]
    pub const fn entries(database_id: String, entries: Vec<mutation_log::SignedEntry>) -> Self {
        Self {
            database_id,
            entries: Some(entries),
            segment: None,
        }
    }

    /// An append of one log segment.
    #[must_use]
    pub const fn segment(database_id: String, segment: crate::SegmentAppend) -> Self {
        Self {
            database_id,
            entries: None,
            segment: Some(segment),
        }
    }

    /// Convert a valid protocol 3 body to the current request type.
    #[must_use]
    pub fn into_current(self) -> Option<crate::LogAppendRequest> {
        match (self.entries, self.segment) {
            (Some(entries), None) => {
                Some(crate::LogAppendRequest::entries(self.database_id, entries))
            }
            (None, Some(segment)) => {
                Some(crate::LogAppendRequest::segment(self.database_id, segment))
            }
            _ => None,
        }
    }
}

/// One page of a protocol 3 `log.read`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogReadAnswer {
    /// The entries in stream order; a stored segment stands in its place as one item.
    pub entries: Vec<ReadItem>,
    /// Present when more may follow: pass it as `cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// One item of a protocol 3 `log.read` page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum ReadItem {
    /// A stored log segment, in its place in the stream.
    Segment {
        /// The segment and a presigned download of its blob.
        segment: crate::SegmentRef,
    },
    /// One signed entry (boxed: the enum would otherwise trip `large_enum_variant`).
    Entry(Box<mutation_log::SignedEntry>),
}

/// `log.append` under protocol 3.
#[derive(Clone, Copy, Debug)]
pub struct LogAppend;

impl Endpoint for LogAppend {
    const ROUTE: Route = Route::LogAppend;
    const INFO: RouteInfo = <crate::LogAppend as Endpoint>::INFO;
    type Request = LogAppendRequest;
    type Answer = LogAppendAnswer;

    fn database_id(request: &Self::Request) -> &str {
        &request.database_id
    }
}

/// `log.read` under protocol 3.
#[derive(Clone, Copy, Debug)]
pub struct LogRead;

impl Endpoint for LogRead {
    const ROUTE: Route = Route::LogRead;
    const INFO: RouteInfo = <crate::LogRead as Endpoint>::INFO;
    type Request = LogReadRequest;
    type Answer = LogReadAnswer;

    fn database_id(request: &Self::Request) -> &str {
        &request.database_id
    }
}

#[cfg(feature = "schema")]
pub(crate) fn contract_schema() -> serde_json::Value {
    #[derive(schemars::JsonSchema)]
    #[allow(dead_code)]
    struct Contract {
        log_append: (LogAppendRequest, crate::LogAppendAnswer),
        log_read: (crate::LogReadRequest, LogReadAnswer),
        rest: crate::openapi::Shared,
        snapshot_manifest: crate::SnapshotManifest,
        stored_row: crate::StoredRow,
    }
    serde_json::to_value(schemars::schema_for!(Contract)).unwrap_or(serde_json::Value::Null)
}

/// The OpenAPI document of protocol 3, as `relay-v3-pin-proof` holds it against the committed one.
#[cfg(feature = "schema")]
#[must_use]
pub fn document() -> serde_json::Value {
    crate::openapi::build(
        &crate::openapi::Flavor {
            protocol: PROTOCOL,
            version: PROTOCOL.to_owned(),
            path,
            revision_header: None,
            closed_entries: true,
            bundle_caps: true,
        },
        &contract_schema(),
    )
}
