//! Minimal unsigned HTTP errors before a request can be authenticated and bound.

use crate::{reply::RefusalCode, ContractError, PROTOCOL, REVISION, U64};
use serde::{Deserialize, Serialize};

/// Pre-authentication HTTP failure. It is not a signed operation receipt or state proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorResponse {
    /// Bulletin major supported by this endpoint.
    pub protocol: u16,
    /// Bulletin revision supported by this endpoint.
    pub revision: u16,
    /// Stable public category, without provider details or echoed untrusted input.
    pub code: RefusalCode,
    /// Optional positive delay for transient service failures, never an authorization extension.
    pub retry_after_ms: Option<U64>,
}

impl ErrorResponse {
    /// Check framing only. Authentication comes from the configured HTTPS endpoint.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.protocol != PROTOCOL || self.revision != REVISION {
            return Err(ContractError::Version);
        }
        if !matches!(
            self.code,
            RefusalCode::Version
                | RefusalCode::Invalid
                | RefusalCode::Unauthorized
                | RefusalCode::TooLarge
                | RefusalCode::RateLimited
                | RefusalCode::Retry
        ) || self.retry_after_ms.is_some_and(|delay| delay.get() == 0)
            || (self.retry_after_ms.is_some()
                && !matches!(self.code, RefusalCode::RateLimited | RefusalCode::Retry))
        {
            return Err(ContractError::Invalid("http.error"));
        }
        Ok(())
    }
}
