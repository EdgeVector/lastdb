//! Relay protocol 1 (`/relay/v1/`). Frozen.
//!
//! Protocol 1 is what every LastDB released before protocol 2 speaks. A relay serves it beside
//! protocol 2 until no released LastDB speaks it; then this module, and `mutation_log::v1`, are
//! deleted, and nothing of protocol 2 changes. `v1/lastdb-cloud-relay-v1.openapi.json` is the
//! document of protocol 1 as it was when protocol 2 began; `relay-v1-pin-proof` (CI job
//! `contracts`) fails when the types here, or a type protocol 1 shares with protocol 2, no
//! longer give that document. A change to a shared type that protocol 1 must not see is made
//! by giving protocol 1 its own copy of the type here first.
//!
//! What differs from protocol 2, and nothing else:
//!
//! - the path prefix and the value of the protocol header, which are part of the signed
//!   message of a request;
//! - every answer names a revision in `X-LastDB-Relay-Revision`;
//! - a signed entry is read openly ([`SignedEntry`]): a field its kind does not have is
//!   dropped;
//! - a snapshot manifest may leave out `version`.
//!
//! Requests and answers that carry no entry are the types of protocol 2. An answer of protocol
//! 1 is written exactly as one of protocol 2, so a relay writes its answers with the protocol 2
//! types and reads `log.append` with [`LogAppendRequest`].

use app_identity_crypto::SigningKey;
use serde::{Deserialize, Serialize};

pub use mutation_log::v1::SignedEntry;

use crate::{
    auth, segment, validate_entries_structure, Endpoint, LogAppendAnswer, LogReadRequest, Refusal,
    RequestHeaders, Route, RouteInfo, SegmentAppend, SegmentRef, SignInput, SnapshotFileEntry,
    VerifiedCaller, MANIFEST_VERSION,
};

/// The protocol version a protocol 1 request names.
pub const PROTOCOL: &str = "1";

/// The last revision of protocol 1. A protocol 1 relay names it on every answer.
pub const REVISION: u32 = 13;

/// The revision as a protocol 1 relay announces it: `1.13`.
#[must_use]
pub fn revision() -> String {
    format!("{PROTOCOL}.{REVISION}")
}

/// The revision a relay announced, from the value of [`answer_headers::REVISION`]. `None` when
/// the value is not `1.<n>`.
#[must_use]
pub fn parse_revision(value: &str) -> Option<u32> {
    let (protocol, revision) = value.trim().split_once('.')?;
    if protocol != PROTOCOL || revision.is_empty() || !revision.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    revision.parse().ok()
}

/// The answer headers of protocol 1. A relay sends them on every answer, a refusal included.
pub mod answer_headers {
    /// The contract revision the relay serves, as [`super::revision`] writes it.
    pub const REVISION: &str = "X-LastDB-Relay-Revision";
}

/// The path of `route` under protocol 1.
#[must_use]
pub const fn path(route: Route) -> &'static str {
    match route {
        Route::LogAppend => "/relay/v1/log/append",
        Route::LogRead => "/relay/v1/log/read",
        Route::LogStreams => "/relay/v1/log/streams",
        Route::LogTrim => "/relay/v1/log/trim",
        Route::BlobPut => "/relay/v1/blob/put",
        Route::BlobGet => "/relay/v1/blob/get",
        Route::BlobList => "/relay/v1/blob/list",
        Route::BlobDrop => "/relay/v1/blob/drop",
        Route::DatabaseReset => "/relay/v1/database/reset",
        Route::LogChanged => "/relay/v1/log/changed",
    }
}

/// The route a protocol 1 request path names, or `None`.
#[must_use]
pub fn route_from_path(request_path: &str) -> Option<Route> {
    Route::ALL
        .into_iter()
        .find(|route| path(*route) == request_path)
}

/// The message a protocol 1 request signature covers.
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

/// The headers of a protocol 1 request. `input.path` is a path of [`path`].
#[must_use]
pub fn sign_request_headers(
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 8] {
    auth::sign_for(PROTOCOL, key, input)
}

/// Verify the headers of a protocol 1 request, as `crate::verify_request` does for protocol 2.
///
/// # Errors
///
/// The refusal to answer with. A request that names another protocol is answered 426.
pub fn verify_request(
    hdrs: &RequestHeaders<'_>,
    path: &str,
    body: &[u8],
    now_secs: u64,
) -> Result<VerifiedCaller, Refusal> {
    auth::verify_for(PROTOCOL, hdrs, path, body, now_secs)
}

/// The body of a protocol 1 `log.append`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LogAppendRequest {
    /// The database the entries belong to.
    pub database_id: String,
    /// The entries, in stream order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entries: Option<Vec<SignedEntry>>,
    /// One log segment in place of `entries`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<SegmentAppend>,
}

impl LogAppendRequest {
    /// The same request with the types of protocol 2: every entry as it was read.
    #[must_use]
    pub fn into_current(self) -> Option<crate::LogAppendRequest> {
        match (self.entries, self.segment) {
            (Some(entries), None) => Some(crate::LogAppendRequest::entries(
                self.database_id,
                entries.into_iter().map(|entry| entry.0).collect(),
            )),
            (None, Some(segment)) => {
                Some(crate::LogAppendRequest::segment(self.database_id, segment))
            }
            _ => None,
        }
    }
}

/// The answer of a protocol 1 `log.read`.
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

impl LogReadAnswer {
    /// The same answer with the types of protocol 2: every entry as it was read.
    #[must_use]
    pub fn into_current(self) -> crate::LogReadAnswer {
        crate::LogReadAnswer {
            entries: self
                .entries
                .into_iter()
                .map(|item| match item {
                    ReadItem::Segment { segment } => crate::ReadItem::Segment { segment },
                    ReadItem::Entry(entry) => crate::ReadItem::Entry(Box::new(entry.0)),
                })
                .collect(),
            cursor: self.cursor,
        }
    }
}

/// One item of a protocol 1 `log.read` page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum ReadItem {
    /// A stored log segment, in its place in the stream.
    Segment {
        /// The segment and a presigned download of its blob.
        segment: SegmentRef,
    },
    /// One signed entry.
    Entry(Box<SignedEntry>),
}

/// `log.append` of protocol 1.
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

/// `log.read` of protocol 1.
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

/// Decode the bytes of a log segment as protocol 1 reads its entries.
///
/// # Errors
///
/// The errors of `crate::decode_segment`.
pub fn decode_segment(
    segment: &SegmentRef,
    bytes: &[u8],
) -> Result<Vec<mutation_log::SignedEntry>, String> {
    segment::decode_segment_with(segment, bytes, |line| {
        serde_json::from_slice::<SignedEntry>(line)
            .ok()
            .map(|entry| entry.0)
    })
}

/// The manifest blob of a snapshot under protocol 1: `version` may be left out.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifest {
    /// Format version. Writers always name [`MANIFEST_VERSION`]; manifests stored by earlier
    /// nodes omit it and read as that version. Their bytes are kept as stored, since a snapshot
    /// entry names the manifest by digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    /// Unique identifier for this upload. Two manifests of equal files still differ by it.
    pub upload_id: String,
    /// Listed files, ascending by path.
    pub files: Vec<SnapshotFileEntry>,
}

impl SnapshotManifest {
    /// A manifest for a new upload. It names [`MANIFEST_VERSION`].
    #[must_use]
    pub const fn new(upload_id: String, files: Vec<SnapshotFileEntry>) -> Self {
        Self {
            version: Some(MANIFEST_VERSION),
            upload_id,
            files,
        }
    }

    /// The bytes of a manifest a node uploads. A new manifest names its version.
    ///
    /// # Errors
    ///
    /// A message when the manifest names no version, or fails [`Self::validate_structure`].
    pub fn upload_bytes(&self) -> Result<Vec<u8>, String> {
        if self.version != Some(MANIFEST_VERSION) {
            return Err("a new snapshot manifest names its format version".into());
        }
        self.validate_structure()?;
        serde_json::to_vec(self).map_err(|_| "cannot encode the manifest".to_owned())
    }

    /// Total byte length across all listed files.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|file| file.bytes).sum()
    }

    /// Validate version, file count, non-empty unique paths, digests, and non-zero lengths.
    ///
    /// # Errors
    ///
    /// Returns a descriptive message when the manifest violates any structural invariant.
    pub fn validate_structure(&self) -> Result<(), String> {
        if let Some(version) = self.version.filter(|&v| v != MANIFEST_VERSION) {
            return Err(format!("unsupported snapshot manifest version {version}"));
        }
        validate_entries_structure(&self.files)
    }
}

/// The OpenAPI document of protocol 1, as `relay-v1-pin-proof` holds it against the committed
/// one.
#[cfg(feature = "schema")]
#[must_use]
pub fn document() -> serde_json::Value {
    #[derive(schemars::JsonSchema)]
    #[allow(dead_code)]
    struct Contract {
        log_append: (LogAppendRequest, LogAppendAnswer),
        log_read: (LogReadRequest, LogReadAnswer),
        rest: crate::openapi::Shared,
        snapshot_manifest: SnapshotManifest,
    }
    crate::openapi::build(
        &crate::openapi::Flavor {
            protocol: PROTOCOL,
            version: revision(),
            path,
            revision_header: Some(answer_headers::REVISION),
            closed_entries: false,
            bundle_caps: false,
        },
        &serde_json::to_value(schemars::schema_for!(Contract)).unwrap_or(serde_json::Value::Null),
    )
}
