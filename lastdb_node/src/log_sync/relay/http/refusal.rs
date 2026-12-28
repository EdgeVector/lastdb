//! Relay refusals that can affect retry and sync state.
use super::{is_transient, ErrorAnswer, ErrorCode};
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

pub(super) fn is_permanent_refusal(status: u16, answer: Option<&ErrorAnswer>) -> bool {
    // A concurrent `blob.drop` can remove an unnamed blob between upload and `log.append`;
    // re-uploading and retrying recovers immediately rather than tripping permanent backoff.
    if status == 404
        && answer.is_some_and(|answer| {
            answer.code == ErrorCode::NotFound
                && matches!(
                    answer.field.as_str(),
                    relay_protocol::error_fields::ENTRIES_FILE
                        | relay_protocol::error_fields::SEGMENT_SHA256
                )
        })
    {
        return false;
    }
    // A future `time` refusal clears once wall-clock time catches up (e.g., local NTP drift).
    if status == 400
        && answer.is_some_and(|answer| {
            answer.code == ErrorCode::InvalidRequest
                && answer.field == relay_protocol::error_fields::ENTRIES_TIME
        })
    {
        return false;
    }
    matches!(status, 400 | 401 | 403 | 404 | 409 | 422)
        || (status == 429 && !is_transient(status, answer))
}
