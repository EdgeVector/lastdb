//! The relay protocols this relay serves side by side: protocol 2 (`/relay/v2/`) and, until no
//! released LastDB speaks it, protocol 1 (`/relay/v1/`, [`relay_protocol::v1`]). A request
//! that names another protocol than the one of its path is answered 426 `upgrade_required`.
//!
//! Protocol 1 differs in three places, all here and in `auth.rs`: the path and protocol value
//! a request signature covers, the revision header on every answer, and the open reading of
//! the entries of a `log.append`. An answer is written the same under both.

use relay_protocol::{v1, Route};

/// The protocol of a request path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Served {
    /// `/relay/v1/`.
    V1,
    /// `/relay/v2/`.
    V2,
}

/// The protocol and route a request path names, or `None` for a path that is no protocol route.
pub(crate) fn served(path: &str) -> Option<(Served, Route)> {
    Route::from_path(path)
        .map(|route| (Served::V2, route))
        .or_else(|| v1::route_from_path(path).map(|route| (Served::V1, route)))
}

/// The body of a protocol 1 `log.append` as protocol 2 writes it: every entry read openly and
/// written again, so a field its kind does not have is dropped as protocol 1 always dropped it.
/// A body that is not a protocol 1 `log.append` is passed on as it is, and refused where it is
/// parsed.
pub(crate) fn append_body(body: Vec<u8>) -> Vec<u8> {
    serde_json::from_slice::<v1::LogAppendRequest>(&body)
        .ok()
        .and_then(|request| serde_json::to_vec(&request.into_current()).ok())
        .unwrap_or(body)
}
