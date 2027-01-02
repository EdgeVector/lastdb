//! Pure request form validators shared by relays.

use crate::{
    error_fields, is_hex64, BlobGetRequest, BlobListRequest, BlobPutRequest, BlobPutStage, Refusal,
};

impl BlobPutRequest {
    /// Validate `database_id`, `sha256`, `bytes > 0`, and (on `Begin`) `max_blob_bytes`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id`, `sha256`, or `bytes`.
    pub fn check(&self, max_blob_bytes: Option<u64>) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if !is_hex64(&self.blob_id) {
            return Err(Refusal::invalid(error_fields::BLOB_ID));
        }
        if self.bytes == 0
            || (self.stage == BlobPutStage::Begin
                && max_blob_bytes.is_some_and(|limit| self.bytes > limit))
        {
            return Err(Refusal::invalid(error_fields::BYTES));
        }
        Ok(())
    }
}

impl BlobGetRequest {
    /// Validate `database_id` and `sha256`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id` or `sha256`.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if !is_hex64(&self.blob_id) {
            return Err(Refusal::invalid(error_fields::BLOB_ID));
        }
        Ok(())
    }
}

impl BlobListRequest {
    /// Validate `database_id` and optional `after` cursor digest.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id` or `after`.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if self.after.as_deref().is_some_and(|a| !is_hex64(a)) {
            return Err(Refusal::invalid(error_fields::AFTER));
        }
        Ok(())
    }
}
