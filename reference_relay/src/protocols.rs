//! The relay protocols this relay serves side by side: protocol 4 (`/relay/v4/`) and, until no
//! released LastDB speaks them, protocols 3, 2 and 1. A request that names another protocol than
//! the one of its path is answered 426 `upgrade_required`.
//!
//! Protocols 1 through 3 retain their locked request shapes and signature versions. Protocol 4
//! adds strict append alternatives and strict segment wrappers in `log.read`.

use relay_protocol::{error_fields, v1, v2, Refusal, Route};

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::handlers::parse_verified;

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

/// A 426 names
/// `minimum_version` 2 for protocols 1 and 2, 3 for protocol 3 and 4 for protocol 4.
pub(crate) fn refusal(served: Option<Served>, refused: Refusal) -> ApiError {
    match served {
        Some(Served::V1 | Served::V2) => ApiError::answer(v2::error_answer(refused)),
        Some(Served::V3) => ApiError::answer(relay_protocol::v3::error_answer(refused)),
        _ => ApiError::from(refused),
    }
}

impl Served {
    /// Decode the signed bytes once with the contract selected by the route.
    pub(crate) fn parse_append(
        self,
        caller: &Caller,
        body: &[u8],
    ) -> ApiResult<relay_protocol::LogAppendRequest> {
        let request = match self {
            Self::V1 => parse_verified::<v1::LogAppend>(caller, body)?.into_current(),
            Self::V2 => parse_verified::<v2::LogAppend>(caller, body)?.into_current(),
            Self::V3 => {
                parse_verified::<relay_protocol::v3::LogAppend>(caller, body)?.into_current()
            }
            Self::V4 => Some(parse_verified::<relay_protocol::LogAppend>(caller, body)?),
        }
        .ok_or_else(|| ApiError::invalid(error_fields::SEGMENT))?;
        if matches!(self, Self::V3 | Self::V4) {
            if let relay_protocol::AppendBody::Entries(entries) = request.body() {
                for entry in entries {
                    relay_protocol::check_bundle_caps(entry).map_err(ApiError::from)?;
                }
            }
        }
        Ok(request)
    }
}
