//! Relay refusals that can affect retry and sync state.
use super::{is_transient, CallError, ErrorAnswer, ErrorCode};

pub(super) fn decode(
    route: relay_protocol::Route,
    status: u16,
    text: &str,
) -> Result<Option<ErrorAnswer>, CallError> {
    // A gateway outage has no relay answer. Keep its transport retry policy.
    if matches!(status, 502..=504) {
        return Ok(None);
    }
    ErrorAnswer::decode_for(route, status, text)
        .map(Some)
        .ok_or_else(|| {
            CallError::text(format!(
                "relay {} returned an invalid HTTP {status} response",
                relay_protocol::v3::path(route)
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
    // A future `lamport` refusal clears once wall-clock time catches up (e.g., local NTP drift).
    if status == 400
        && answer.is_some_and(|answer| {
            answer.code == ErrorCode::InvalidRequest
                && answer.field == relay_protocol::error_fields::ENTRIES_LAMPORT
        })
    {
        return false;
    }
    matches!(status, 400 | 401 | 403 | 404 | 409 | 422)
        || (status == 429 && !is_transient(status, answer))
}
