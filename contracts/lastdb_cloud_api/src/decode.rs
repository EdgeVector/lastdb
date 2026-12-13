//! Decode LastDB Cloud JSON replies by HTTP status.
//!
//! A 2xx body is the route's success type. A non-2xx body is [`CloudApiError`], the one
//! refusal type, and the caller matches its closed `code`. Never probe a success body as the
//! error type, and never read a meaning out of a body that is not the error type.

use crate::error::{CloudApiError, CloudErrorCode};
use serde::de::DeserializeOwned;

/// Why a cloud JSON reply is not the route success type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CloudReplyError {
    /// A 2xx body that is not the success type.
    Shape,
    /// A non-2xx answer with the contract's refusal body.
    Refused {
        /// HTTP status of the answer.
        status: u16,
        /// The refusal.
        error: Box<CloudApiError>,
    },
    /// A non-2xx answer whose body is not the contract's refusal (a gateway's own answer,
    /// or no body). Only the status is known.
    Undeclared {
        /// HTTP status of the answer.
        status: u16,
    },
}

impl CloudReplyError {
    /// The refusal code, when the answer is a declared refusal.
    #[must_use]
    pub fn code(&self) -> Option<CloudErrorCode> {
        self.refusal().map(|error| error.code)
    }

    /// The declared refusal, when the answer is one.
    #[must_use]
    pub fn refusal(&self) -> Option<&CloudApiError> {
        match self {
            Self::Refused { error, .. } => Some(error),
            Self::Shape | Self::Undeclared { .. } => None,
        }
    }
}

/// Decode a non-2xx answer: the contract's [`CloudApiError`], or an undeclared refusal.
#[must_use]
pub fn decode_refusal(status: u16, bytes: &[u8]) -> CloudReplyError {
    match serde_json::from_slice::<CloudApiError>(bytes) {
        Ok(error) => CloudReplyError::Refused {
            status,
            error: Box::new(error),
        },
        Err(_) => CloudReplyError::Undeclared { status },
    }
}

/// Decode a cloud JSON reply from its HTTP status.
///
/// - 2xx → `R` (the route success type from [`crate::route::ROUTES`])
/// - anything else → [`decode_refusal`]; never as a success probe
pub fn decode_json_reply<R: DeserializeOwned>(
    status: u16,
    bytes: &[u8],
) -> Result<R, CloudReplyError> {
    if (200..300).contains(&status) {
        return serde_json::from_slice(bytes).map_err(|_| CloudReplyError::Shape);
    }
    Err(decode_refusal(status, bytes))
}
