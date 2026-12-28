//! A relay call that failed: the text a caller prints, and the relay's answer when it gave one
//! other than 200.

use relay_protocol::{ErrorAnswer, ErrorCode};

/// A relay call that failed: the text a caller prints, and the relay's answer when it gave one
/// other than 200.
pub(in crate::log_sync) struct CallError {
    pub(in crate::log_sync) message: String,
    /// The HTTP status of the relay's answer, when it answered other than 200.
    pub(in crate::log_sync) status: Option<u16>,
    /// The body of that answer, when it is an [`ErrorAnswer`].
    pub(in crate::log_sync) answer: Option<ErrorAnswer>,
    /// True when no HTTP answer arrived (the request failed, or the body could not be read).
    pub(in crate::log_sync) transport: bool,
}

impl CallError {
    pub(in crate::log_sync) fn text(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            answer: None,
            transport: false,
        }
    }

    /// The relay could not be reached: no answer came.
    pub(in crate::log_sync) fn transport(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            answer: None,
            transport: true,
        }
    }

    /// The relay's error answer, when it answered with `status`.
    pub(in crate::log_sync) fn refusal(&self, status: u16) -> Option<&ErrorAnswer> {
        self.answer.as_ref().filter(|_| self.status == Some(status))
    }

    /// True when the relay could not be reached: no answer came, or the answer was a 5xx after
    /// the client's own retries. Any other answer is the relay's word on the request.
    pub(in crate::log_sync) fn not_reached(&self) -> bool {
        self.transport
            || self
                .status
                .is_some_and(|status| (500..600).contains(&status))
    }

    /// True when the relay answered HTTP 404 with code `not_found`.
    pub(in crate::log_sync) fn is_not_found(&self) -> bool {
        self.refusal(404)
            .is_some_and(|answer| answer.code == ErrorCode::NotFound)
    }

    /// True when the relay answered HTTP 403 with code `forbidden`.
    pub(in crate::log_sync) fn is_forbidden(&self) -> bool {
        self.refusal(403)
            .is_some_and(|answer| answer.code == ErrorCode::Forbidden)
    }

    /// True when the relay answered HTTP 403 `forbidden` with field `retired`.
    pub(in crate::log_sync) fn is_retired(&self) -> bool {
        self.refusal(403)
            .is_some_and(|answer| answer.code == ErrorCode::Forbidden && answer.field == "retired")
    }

    /// True when a 403 `forbidden` is not a retired database (an unborn or grant refusal).
    pub(in crate::log_sync) fn is_unborn_403(&self) -> bool {
        self.is_forbidden() && !self.is_retired() && !self.is_payment()
    }

    /// True when billing refused the owner.
    pub(in crate::log_sync) fn is_payment(&self) -> bool {
        self.answer.as_ref().is_some_and(|answer| {
            answer.code == ErrorCode::PaymentRequired || answer.is_payment_failed()
        }) || crate::host::cloud_sync::is_payment_refusal(&self.message)
    }
}

impl From<CallError> for String {
    fn from(error: CallError) -> Self {
        error.message
    }
}

impl From<String> for CallError {
    fn from(message: String) -> Self {
        Self::text(message)
    }
}

impl From<&str> for CallError {
    fn from(message: &str) -> Self {
        Self::text(message)
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl AsRef<str> for CallError {
    fn as_ref(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Debug for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallError")
            .field("message", &self.message)
            .field("status", &self.status)
            .field("transport", &self.transport)
            .finish()
    }
}
