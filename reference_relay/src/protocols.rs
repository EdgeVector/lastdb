//! The relay protocols this relay serves side by side: protocol 3 (`/relay/v3/`) and, until no
//! released LastDB speaks them, protocol 2 (`/relay/v2/`, [`relay_protocol::v2`]) and protocol 1
//! (`/relay/v1/`, [`relay_protocol::v1`]). A request that names another protocol than the one of
//! its path is answered 426 `upgrade_required`.
//!
//! Protocol 2 differs from protocol 3 in the path and protocol value a request signature covers,
//! the `minimum_version` of a 426 (2, as protocol 2 always answered), and the bundle caps a
//! protocol 3 `log.append` is held to ([`relay_protocol::check_bundle_caps`]). Protocol 1 differs
//! as protocol 2 does, and also in the revision header on every answer and the open reading of
//! the entries of a `log.append`. An answer is written the same under all three.

use relay_protocol::{v1, v2, Refusal, Route};

use crate::error::ApiError;

/// The protocol of a request path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Served {
    /// `/relay/v1/`.
    V1,
    /// `/relay/v2/`.
    V2,
    /// `/relay/v3/`.
    V3,
}

/// The protocol and route a request path names, or `None` for a path that is no protocol route.
pub(crate) fn served(path: &str) -> Option<(Served, Route)> {
    Route::from_path(path)
        .map(|route| (Served::V3, route))
        .or_else(|| v2::route_from_path(path).map(|route| (Served::V2, route)))
        .or_else(|| v1::route_from_path(path).map(|route| (Served::V1, route)))
}

/// The answer to a refusal by a protocol rule under `served`. A 426 of protocols 1 and 2 names
/// `minimum_version` 2, as it did before protocol 3; one of protocol 3 names 3.
pub(crate) fn refusal(served: Option<Served>, refused: Refusal) -> ApiError {
    match served {
        Some(Served::V1 | Served::V2) => ApiError::answer(v2::error_answer(refused)),
        _ => ApiError::from(refused),
    }
}

/// Hold every entry of a protocol 3 `log.append` to the bundle caps of the protocol. A body that
/// is not a `log.append` is passed on, and refused where it is parsed.
pub(crate) fn check_append(body: &[u8]) -> Result<(), ApiError> {
    let Ok(request) = serde_json::from_slice::<relay_protocol::LogAppendRequest>(body) else {
        return Ok(());
    };
    for entry in request.entries.iter().flatten() {
        relay_protocol::check_bundle_caps(entry).map_err(ApiError::from)?;
    }
    Ok(())
}

/// The body of a protocol 1 `log.append` as protocols 2 and 3 write it: every entry read openly
/// and written again, so a field its kind does not have is dropped as protocol 1 always dropped
/// it.
/// A body that is not a protocol 1 `log.append` is passed on as it is, and refused where it is
/// parsed.
pub(crate) fn append_body(body: Vec<u8>) -> Vec<u8> {
    serde_json::from_slice::<v1::LogAppendRequest>(&body)
        .ok()
        .and_then(|request| serde_json::to_vec(&request.into_current()).ok())
        .unwrap_or(body)
}
