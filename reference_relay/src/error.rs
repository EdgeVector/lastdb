//! Refusals, answered as the protocol's [`ErrorAnswer`] with the status of its code.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use relay_protocol::{ErrorAnswer, ErrorCode};

/// A relay refusal: the protocol error answer, sent with the status its code carries.
#[derive(Debug, Clone)]
pub(crate) struct ApiError(ErrorAnswer);

impl ApiError {
    pub(crate) fn unauthorized(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthorized, field)
    }

    pub(crate) fn forbidden(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, field)
    }

    pub(crate) fn invalid(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, field)
    }

    pub(crate) fn not_found(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, field)
    }

    pub(crate) fn conflict(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, field)
    }

    /// Internal storage or relay failure (HTTP 500 `unavailable`).
    pub(crate) fn unavailable(field: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unavailable, field)
    }

    fn new(code: ErrorCode, field: impl Into<String>) -> Self {
        Self(ErrorAnswer::new(code, field))
    }
}

/// A refusal by a protocol rule (`relay_protocol::Refusal`).
impl From<relay_protocol::Refusal> for ApiError {
    fn from(refusal: relay_protocol::Refusal) -> Self {
        Self(ErrorAnswer::from(refusal))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.code.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self.0)).into_response()
    }
}

pub(crate) type ApiResult<T> = Result<T, ApiError>;
