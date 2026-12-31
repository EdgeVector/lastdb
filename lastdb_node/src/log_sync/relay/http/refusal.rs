//! Relay refusals that can affect retry and sync state.
use super::{ErrorAnswer, ErrorCode};
use crate::log_sync::relay::CallError;

pub(super) fn decode(
    route: relay_protocol::Route,
    status: u16,
    text: &str,
) -> Result<Option<ErrorAnswer>, CallError> {
    // A gateway outage has no relay answer. Keep its transport retry policy.
    if matches!(status, 502..=504) {
        return Ok(None);
    }
    // A pre-directory relay can reject the path before dispatching an endpoint.
    // Keep this compatibility response out of the frozen endpoint contract.
    if route == relay_protocol::Route::AccountDatabases && status == 404 {
        let missing = ErrorAnswer::new(ErrorCode::NotFound, "http.route");
        if serde_json::from_str::<ErrorAnswer>(text).ok().as_ref() == Some(&missing) {
            return Ok(Some(missing));
        }
    }
    ErrorAnswer::decode_for(route, status, text)
        .map(Some)
        .ok_or_else(|| {
            CallError::text(format!(
                "relay {} returned an invalid HTTP {status} response",
                route.path()
            ))
        })
}
