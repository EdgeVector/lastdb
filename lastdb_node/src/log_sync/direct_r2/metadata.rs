//! Durable, exact write-ahead intent for small signed metadata publications.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::Path;

use app_identity_crypto::hex_lower;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cloud_log_storage::{WriteCondition, WriteReceipt, WriteTarget};
use relay_protocol::MANIFEST_LIMIT;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::outbox::{persist_new, sync_parent};
use super::DirectWriter;

/// One journal path belongs to one metadata object, protected by the caller's owner-turn lock.
#[derive(Serialize, Deserialize)]
pub struct MetadataIntent {
    upload_id: String,
    target: WriteTarget,
    condition: WriteCondition,
    blob_id: String,
    sealed: String,
}

impl MetadataIntent {
    /// Stage exact ciphertext and the CAS expectation before any upload permission is requested.
    /// When retrying a not-yet-settled write, load this intent before preparing any new ciphertext.
    ///
    /// # Errors
    /// Refuses an unsafe condition, oversized metadata, or a different unsettled write.
    pub fn stage(
        path: &Path,
        target: WriteTarget,
        condition: WriteCondition,
        bytes: &[u8],
    ) -> Result<Self, String> {
        condition.validate(&target)?;
        if bytes.is_empty() || bytes.len() as u64 > MANIFEST_LIMIT {
            return Err("direct R2 metadata intent exceeds its byte limit or is empty".into());
        }
        let blob_id = hex_lower(&Sha256::digest(bytes));
        if let Some(current) = Self::load(path)? {
            return current.check_exact(&target, &condition, &blob_id);
        }
        let candidate = Self {
            upload_id: hex_lower(&rand::random::<[u8; 32]>()),
            target,
            condition,
            blob_id,
            sealed: URL_SAFE_NO_PAD.encode(bytes),
        };
        if !persist_new(path, &candidate.upload_id, &candidate)? {
            return Self::load(path)?
                .ok_or("direct R2 metadata intent disappeared during staging")?
                .check_exact(&candidate.target, &candidate.condition, &candidate.blob_id);
        }
        Ok(candidate)
    }

    /// Read the exact pending request without rebuilding signed bytes or choosing another ID.
    ///
    /// # Errors
    /// Refuses corrupt or oversized records.
    pub fn load(path: &Path) -> Result<Option<Self>, String> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("cannot open direct R2 metadata intent".into()),
        };
        let bound = MANIFEST_LIMIT * 2 + 4096;
        let mut bytes = Vec::new();
        file.take(bound + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read direct R2 metadata intent")?;
        if bytes.len() as u64 > bound {
            return Err("direct R2 metadata intent exceeds its journal limit".into());
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "invalid direct R2 metadata intent".into())
    }

    /// Confirm with the authority and then retire the exact local intent. Failure leaves it intact.
    ///
    /// # Errors
    /// Refuses mutated journal data, changed request identity, an unsettled write or I/O failure.
    pub async fn publish(self, path: &Path, writer: &DirectWriter) -> Result<WriteReceipt, String> {
        self.publish_checked(path, writer)
            .await
            .map_err(String::from)
    }

    pub(in crate::log_sync::direct_r2) async fn publish_checked(
        self,
        path: &Path,
        writer: &DirectWriter,
    ) -> Result<WriteReceipt, super::AdmissionError> {
        let raw = URL_SAFE_NO_PAD
            .decode(&self.sealed)
            .map_err(|_| "invalid direct R2 metadata ciphertext")?;
        if !relay_protocol::is_hex64(&self.upload_id)
            || raw.is_empty()
            || raw.len() as u64 > MANIFEST_LIMIT
            || hex_lower(&Sha256::digest(&raw)) != self.blob_id
        {
            return Err("direct R2 metadata intent did not verify".into());
        }
        let receipt = writer
            .put_exact_checked(
                self.target.clone(),
                self.condition.clone(),
                &self.upload_id,
                &raw,
            )
            .await?
            .into_receipt()
            .map_err(super::AdmissionError::from)?;
        let current =
            Self::load(path)?.ok_or("direct R2 metadata intent is missing after receipt")?;
        if current.upload_id != self.upload_id {
            return Err("direct R2 metadata intent changed; preserved".into());
        }
        current.check_exact(&self.target, &self.condition, &self.blob_id)?;
        fs::remove_file(path).map_err(|_| "cannot retire confirmed direct R2 metadata intent")?;
        sync_parent(path).map_err(|_| "cannot sync direct R2 metadata journal directory")?;
        Ok(receipt)
    }

    fn check_exact(
        self,
        target: &WriteTarget,
        condition: &WriteCondition,
        blob_id: &str,
    ) -> Result<Self, String> {
        if &self.target != target || &self.condition != condition || self.blob_id != blob_id {
            return Err(
                "another direct R2 metadata write is pending; original bytes preserved".into(),
            );
        }
        Ok(self)
    }
}
