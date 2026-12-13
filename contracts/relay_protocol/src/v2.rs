//! Relay protocol 2 (`/relay/v2/`). Frozen.
//!
//! Protocol 2 is what every LastDB released before protocol 3 speaks. A relay serves it beside
//! protocol 3 until no released LastDB speaks it; then this module is deleted, and nothing of
//! protocol 3 changes. `v2/lastdb-cloud-relay-v2.openapi.json` is the document of protocol 2 as
//! it was when protocol 3 began; `relay-v2-pin-proof` (CI job `contracts`) fails when the types
//! here, or a type protocol 2 shares with protocol 3, no longer give that document. A change to a
//! shared type that protocol 2 must not see is made by giving protocol 2 its own copy of the type
//! here first.
//!
//! What differs from protocol 3, and nothing else:
//!
//! - the path prefix and the value of the protocol header, which are part of the signed
//!   message of a request;
//! - a 426 `upgrade_required` answer names [`MINIMUM_PROTOCOL_VERSION`] 2 ([`error_answer`]);
//! - the document does not bound the `blob_size` and `change_count` of a `bundle` entry, and a
//!   protocol 2 relay applies no bundle caps of the protocol ([`crate::check_bundle_caps`] is
//!   protocol 3's).
//!
//! Every request and answer is the type of protocol 3: the bytes of a protocol 2 request and
//! answer are the bytes of protocol 3, so a relay reads and writes both with the crate root types.

use app_identity_crypto::SigningKey;

use crate::{
    auth, ErrorAnswer, ErrorCode, Refusal, RequestHeaders, Route, SignInput, VerifiedCaller,
};

/// The protocol version a protocol 2 request names.
pub const PROTOCOL: &str = "2";

/// The protocol version a protocol 2 426 `upgrade_required` answer names as the minimum.
pub const MINIMUM_PROTOCOL_VERSION: u32 = 2;

/// The path of `route` under protocol 2.
#[must_use]
pub const fn path(route: Route) -> &'static str {
    match route {
        Route::LogAppend => "/relay/v2/log/append",
        Route::LogRead => "/relay/v2/log/read",
        Route::LogStreams => "/relay/v2/log/streams",
        Route::LogTrim => "/relay/v2/log/trim",
        Route::BlobPut => "/relay/v2/blob/put",
        Route::BlobGet => "/relay/v2/blob/get",
        Route::BlobList => "/relay/v2/blob/list",
        Route::BlobDrop => "/relay/v2/blob/drop",
        Route::DatabaseReset => "/relay/v2/database/reset",
        Route::LogChanged => "/relay/v2/log/changed",
    }
}

/// The route a protocol 2 request path names, or `None`.
#[must_use]
pub fn route_from_path(request_path: &str) -> Option<Route> {
    Route::ALL
        .into_iter()
        .find(|route| path(*route) == request_path)
}

/// The message a protocol 2 request signature covers.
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

/// The headers of a protocol 2 request. `input.path` is a path of [`path`].
#[must_use]
pub fn sign_request_headers(
    key: &SigningKey,
    input: &SignInput<'_>,
) -> [(&'static str, String); 8] {
    auth::sign_for(PROTOCOL, key, input)
}

/// Verify the headers of a protocol 2 request, as `crate::verify_request` does for protocol 3.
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

/// The error answer of a refusal under protocol 2: a 426 names [`MINIMUM_PROTOCOL_VERSION`].
#[must_use]
pub fn error_answer(refusal: Refusal) -> ErrorAnswer {
    let mut answer = ErrorAnswer::new(refusal.code, refusal.field);
    if refusal.code == ErrorCode::UpgradeRequired {
        answer.minimum_version = Some(MINIMUM_PROTOCOL_VERSION);
    }
    answer
}

/// The OpenAPI document of protocol 2, as `relay-v2-pin-proof` holds it against the committed
/// one.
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
            bundle_caps: false,
        },
        &crate::openapi::contract_schema(),
    )
}
