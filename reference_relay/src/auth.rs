//! HTTP `nodeSignature` verification delegated to [`relay_protocol::verify_request`].
//!
//! Returns the verified caller node key; grant gating lives in `gate.rs` and never runs
//! AcceptEntry.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::header::HOST;
use axum::http::uri::Authority;
use axum::http::{HeaderMap, Uri};
use relay_protocol::{headers, RequestHeaders};

use crate::error::ApiResult;

/// Verified caller of one relay request.
pub(crate) use relay_protocol::VerifiedCaller as Caller;

/// Verify the protocol's request headers ([`relay_protocol::headers`]) over the raw request body
/// for `path`. Enforces weak-key rejection, strict 86-char unpadded base64url signatures, and
/// `±SKEW_SECS` timestamp skew through [`relay_protocol::verify_request`]. The host the
/// signature covers is the `Host` header of the request (or the authority of its URI): this
/// relay runs on one local address, so the host a client reached it at is the one it serves.
pub(crate) fn verify_request(
    map: &HeaderMap,
    uri: &Uri,
    path: &str,
    body: &[u8],
) -> ApiResult<Caller> {
    let get = |name: &str| map.get(name).and_then(|v| v.to_str().ok());
    let host = get(HOST.as_str())
        .or_else(|| uri.authority().map(Authority::as_str))
        .unwrap_or_default();
    let hdrs = RequestHeaders {
        protocol: get(headers::PROTOCOL),
        signer: get(headers::SIGNER),
        database_id: get(headers::DATABASE_ID),
        issued_at_secs: get(headers::ISSUED_AT_SECS),
        nonce: get(headers::NONCE),
        signature: get(headers::SIGNATURE),
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Ok(relay_protocol::verify_request_with_file(
        &hdrs,
        host,
        path,
        body,
        now_secs,
        get(headers::FILE_NAME),
    )?)
}
