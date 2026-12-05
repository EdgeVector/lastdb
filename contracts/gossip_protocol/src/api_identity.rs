//! Deterministic control-envelope identity and bounded replay lifetime. No nonce database.

use sha2::{Digest, Sha256};

use super::ControlRequest;
use crate::{ContractError, Hex32, StatementBody, U64};

/// Maximum control-envelope lifetime relative to the service's current upper-time bound.
pub const MAX_CONTROL_REQUEST_LIFETIME_MS: u64 = 60_000;

impl ControlRequest {
    /// Bind the complete body, including deadline, with request_id replaced by all zero.
    /// Changing a compacted request's deadline necessarily changes its envelope identity.
    pub fn derived_request_id(&self) -> Result<Hex32, ContractError> {
        let mut unsigned = self.clone();
        unsigned.request_id = Hex32::ZERO;
        let value = serde_json::to_value(&unsigned).map_err(|_| ContractError::Encoding)?;
        let json =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        if json.len() > crate::MAX_CONTROL_BYTES {
            return Err(ContractError::Invalid("control.request_bytes"));
        }
        let mut hash = Sha256::new();
        hash.update(b"lastdb-r2-control-request-id-v1\0");
        hash.update(json);
        Ok(Hex32::from_bytes(hash.finalize().into()))
    }

    /// Finalize a request body before signing; stable operation ids inside it remain unchanged.
    pub fn bind_request_id(mut self) -> Result<Self, ContractError> {
        self.request_id = self.derived_request_id()?;
        self.check()?;
        Ok(self)
    }

    /// Reject expired, overlong or overflowing deadlines before executing the request.
    /// Retry identical signed bytes within this window; afterwards sign a fresh reconciliation.
    pub fn check_lifetime(&self, upper_now_ms: U64) -> Result<(), ContractError> {
        self.check()?;
        let maximum = upper_now_ms
            .get()
            .checked_add(MAX_CONTROL_REQUEST_LIFETIME_MS)
            .ok_or(ContractError::Invalid("control.deadline_overflow"))?;
        if self.not_after_ms <= upper_now_ms || self.not_after_ms.get() > maximum {
            return Err(ContractError::Invalid("control.deadline"));
        }
        Ok(())
    }
}
