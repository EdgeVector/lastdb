//! The relay protocols this relay serves side by side: protocol 4 (`/relay/v4/`) and, until no
//! released LastDB speaks them, protocols 3, 2 and 1. A request that names another protocol than
//! the one of its path is answered 426 `upgrade_required`.
//!
//! Protocols 1 through 3 retain their locked request shapes and signature versions. Protocol 4
//! adds strict append alternatives and strict segment wrappers in `log.read`.

use relay_protocol::{error_fields, v1, v2, Refusal, Route};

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
    /// `/relay/v4/`.
    V4,
}

/// The protocol and route a request path names, or `None` for a path that is no protocol route.
pub(crate) fn served(path: &str) -> Option<(Served, Route)> {
    Route::from_path(path)
        .map(|route| (Served::V4, route))
        .or_else(|| relay_protocol::v3::route_from_path(path).map(|route| (Served::V3, route)))
        .or_else(|| v2::route_from_path(path).map(|route| (Served::V2, route)))
        .or_else(|| v1::route_from_path(path).map(|route| (Served::V1, route)))
}

/// The answer to a refusal by a protocol rule under `served`. A 426 of protocols 1 and 2 names
/// `minimum_version` 2 for protocols 1 and 2, 3 for protocol 3 and 4 for protocol 4.
pub(crate) fn refusal(served: Option<Served>, refused: Refusal) -> ApiError {
    match served {
        Some(Served::V1 | Served::V2) => ApiError::answer(v2::error_answer(refused)),
        Some(Served::V3) => ApiError::answer(relay_protocol::v3::error_answer(refused)),
        _ => ApiError::from(refused),
    }
}

/// Hold every entry of a protocol 4 `log.append` to the bundle caps of the protocol. A body that
/// is not a `log.append` is passed on, and refused where it is parsed.
pub(crate) fn check_append(served: Served, body: &[u8]) -> Result<(), ApiError> {
    let entries = match served {
        Served::V3 => serde_json::from_slice::<relay_protocol::v3::LogAppendRequest>(body)
            .ok()
            .and_then(|request| request.entries),
        Served::V4 => match serde_json::from_slice::<relay_protocol::LogAppendRequest>(body) {
            Ok(relay_protocol::LogAppendRequest::Entries { entries, .. }) => Some(entries),
            _ => None,
        },
        Served::V1 | Served::V2 => None,
    };
    for entry in entries.iter().flatten() {
        relay_protocol::check_bundle_caps(entry).map_err(ApiError::from)?;
    }
    Ok(())
}

/// The body of a protocol 1 `log.append` as protocols 2 and 3 write it: every entry read openly
/// and written again, so a field its kind does not have is dropped as protocol 1 always dropped
/// it.
/// A body that is not a protocol 1 `log.append` is passed on as it is, and refused where it is
/// parsed.
pub(crate) fn append_body(served: Served, body: Vec<u8>) -> Result<Vec<u8>, ApiError> {
    let request = match served {
        Served::V1 => match serde_json::from_slice::<v1::LogAppendRequest>(&body) {
            Ok(request) => request
                .into_current()
                .ok_or_else(|| ApiError::invalid(error_fields::SEGMENT))?,
            Err(_) => return Ok(body),
        },
        Served::V2 | Served::V3 => {
            match serde_json::from_slice::<relay_protocol::v3::LogAppendRequest>(&body) {
                Ok(request) => request
                    .into_current()
                    .ok_or_else(|| ApiError::invalid(error_fields::SEGMENT))?,
                Err(_) => return Ok(body),
            }
        }
        Served::V4 => return Ok(body),
    };
    serde_json::to_vec(&request).map_err(|_| ApiError::invalid(error_fields::BODY))
}
