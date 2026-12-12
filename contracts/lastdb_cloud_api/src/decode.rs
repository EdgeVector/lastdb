//! Decode LastDB Cloud JSON replies by HTTP status.
//!
//! A 2xx body is the route's success type. A non-2xx body is [`CloudApiError`].
//! Never probe a success body as the closed error envelope: unknown fields deny.

use crate::auth::CloudApiError;
use serde::de::DeserializeOwned;

/// Why a cloud JSON reply did not decode as the route success type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CloudReplyError {
    /// 2xx body did not match the success type.
    Shape,
    /// Non-2xx body (and optional server detail from [`CloudApiError`]).
    Http { status: u16, detail: Option<String> },
}

/// Decode a cloud JSON reply from its HTTP status.
///
/// - 2xx → `R` (the route success type from [`crate::route::ROUTES`])
/// - anything else → [`CloudApiError`] for the message; never as a success probe
pub fn decode_json_reply<R: DeserializeOwned>(
    status: u16,
    bytes: &[u8],
) -> Result<R, CloudReplyError> {
    if (200..300).contains(&status) {
        return serde_json::from_slice(bytes).map_err(|_| CloudReplyError::Shape);
    }
    let envelope = serde_json::from_slice::<CloudApiError>(bytes).unwrap_or_default();
    let detail = envelope
        .error
        .or(envelope.message)
        .map(|m| m.trim().to_owned())
        .filter(|m| !m.is_empty() && m.len() <= 256 && !m.chars().any(char::is_control));
    Err(CloudReplyError::Http { status, detail })
}
