//! HTTP `nodeSignature` verification delegated to [`relay_protocol::verify_request`].
//!
//! Returns the verified caller node key; grant gating lives in `gate.rs` and never runs
//! AcceptEntry.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use relay_protocol::{headers, RequestHeaders};

use crate::error::ApiResult;

/// Verified caller of one relay request.
pub(crate) use relay_protocol::VerifiedCaller as Caller;

/// Verify the protocol's request headers ([`relay_protocol::headers`]) over the raw request body
/// for `path`. Enforces weak-key rejection, strict 86-char unpadded base64url signatures, and
/// `±SKEW_SECS` timestamp skew through [`relay_protocol::verify_request`].
pub(crate) fn verify_request(map: &HeaderMap, path: &str, body: &[u8]) -> ApiResult<Caller> {
    let get = |name: &str| map.get(name).and_then(|v| v.to_str().ok());
    let hdrs = RequestHeaders {
        protocol: get(headers::PROTOCOL),
        node_key: get(headers::NODE_KEY),
        database_id: get(headers::DATABASE_ID),
        device_id: get(headers::DEVICE_ID),
        issued_at: get(headers::ISSUED_AT),
        nonce: get(headers::NONCE),
        signature: get(headers::SIGNATURE),
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let served = crate::protocols::served(path).map(|(served, _)| served);
    let verified = match served {
        Some(crate::protocols::Served::V1) => {
            relay_protocol::v1::verify_request(&hdrs, path, body, now_secs)
        }
        Some(crate::protocols::Served::V2) => {
            relay_protocol::v2::verify_request(&hdrs, path, body, now_secs)
        }
        Some(crate::protocols::Served::V3) => {
            relay_protocol::v3::verify_request(&hdrs, path, body, now_secs)
        }
        _ => relay_protocol::verify_request(&hdrs, path, body, now_secs),
    };
    verified.map_err(|refusal| crate::protocols::refusal(served, refusal))
}
