//! Pure request form validators shared by relays.

use crate::{
    error_fields, is_hex64, BlobGetRequest, BlobListRequest, BlobPutRequest, BlobPutStage,
    LogChangedRequest, LogReadRequest, LogStreamsRequest, LogTrimRequest, Refusal, CURSOR_MAX_LEN,
    MAX_BATCH, MAX_CHANGED_DATABASES,
};

impl LogReadRequest {
    /// Validate `limit` and return the effective page size (`1..=MAX_BATCH`).
    ///
    /// # Errors
    ///
    /// - 400 `invalid_request` (field `limit`) when `limit == Some(0)`
    /// - 400 `batch_too_large` (field `limit`) when `limit > MAX_BATCH`
    pub fn check_limit(&self) -> Result<usize, Refusal> {
        match self.limit {
            None => Ok(MAX_BATCH),
            Some(0) => Err(Refusal::invalid(error_fields::LIMIT)),
            Some(n) if u64::from(n) > MAX_BATCH as u64 => {
                Err(Refusal::batch_too_large(error_fields::LIMIT))
            }
            Some(n) => Ok(n as usize),
        }
    }

    /// Validate the relay-independent fields of a `log.read` request (everything except opaque
    /// cursor decoding and `limit`).
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming the offending field.
    pub fn check_form(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if let Some(cursor) = self.cursor.as_deref() {
            if cursor.is_empty() || cursor.len() > CURSOR_MAX_LEN || self.from_seq.is_some() {
                return Err(Refusal::invalid(error_fields::CURSOR));
            }
            if self.signer.as_deref().is_some_and(|k| !is_hex64(k)) {
                return Err(Refusal::invalid(error_fields::SIGNER));
            }
            if self.stream.as_deref().is_some_and(|d| !is_hex64(d)) {
                return Err(Refusal::invalid(error_fields::STREAM));
            }
            return Ok(());
        }
        if self.from_seq == Some(0) {
            return Err(Refusal::invalid(error_fields::FROM_SEQ));
        }
        let Some(signer) = self.signer.as_deref() else {
            return Err(Refusal::invalid(error_fields::SIGNER));
        };
        if !is_hex64(signer) {
            return Err(Refusal::invalid(error_fields::SIGNER));
        }
        if self.stream.as_deref().is_some_and(|d| !is_hex64(d)) {
            return Err(Refusal::invalid(error_fields::STREAM));
        }
        Ok(())
    }

    /// Validate both form and limit of a `log.read` request.
    ///
    /// # Errors
    ///
    /// Returns the first refusal from [`Self::check_form`] or [`Self::check_limit`].
    pub fn check(&self) -> Result<usize, Refusal> {
        self.check_form()?;
        self.check_limit()
    }
}

impl LogStreamsRequest {
    /// Validate `database_id` and optional `signer`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id` or `signer`.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if self.signer.as_deref().is_some_and(|k| !is_hex64(k)) {
            return Err(Refusal::invalid(error_fields::SIGNER));
        }
        Ok(())
    }
}

impl LogChangedRequest {
    /// Validate `database_id` and `databases`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id` or `databases`.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if self.databases.is_empty()
            || self.databases.len() > MAX_CHANGED_DATABASES
            || self.databases[0] != self.database_id
            || !self.databases.iter().all(|id| is_hex64(id))
        {
            return Err(Refusal::invalid(error_fields::DATABASES));
        }
        let mut seen = std::collections::BTreeSet::new();
        if !self.databases.iter().all(|id| seen.insert(id.as_str())) {
            return Err(Refusal::invalid(error_fields::DATABASES));
        }
        Ok(())
    }
}

impl LogTrimRequest {
    /// Validate `database_id`, `stream`, and `seq >= 1`.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming `database_id`, `stream`, or `seq`.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid(error_fields::DATABASE_ID));
        }
        if !is_hex64(&self.stream) {
            return Err(Refusal::invalid(error_fields::STREAM));
        }
        if self.seq == 0 {
            return Err(Refusal::invalid(error_fields::SEQ));
        }
        Ok(())
    }
}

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
        if self
            .file_name
            .as_deref()
            .is_some_and(|name| !is_hex64(name))
        {
            return Err(Refusal::invalid(error_fields::FILE_NAME));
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
