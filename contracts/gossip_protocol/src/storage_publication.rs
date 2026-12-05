//! Exact immutable publication statements; authorization is separate from these shape checks.

use serde::{Deserialize, Serialize};

use crate::{ContractError, FileIdentity, Hex32, Lane, Scope, StatementBody, MAX_SEEN_HASHES, U64};

use super::{
    check_file_scope, check_upload_budget, AllocationId, B2VersionRef, R2ObjectKind, R2ObjectRef,
    SlotId, UploadIntent, MAX_STORAGE_ITEMS,
};

/// The operation permission that ExeMem checked at admission time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationPurpose {
    /// Owner-authored published metadata or mutations.
    Publisher,
    /// A member's direct write, requiring current write permission.
    Direct,
    /// An owner-sealed proposal; this is not accepted record state.
    Proposal,
    /// Owner-only progress from an independent maintenance stream.
    Maintenance,
}

/// A protected B2 version and the exact independently signed physical receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct B2ReceiptCommitment {
    /// Exact bytes/version needed by the log file.
    pub object: B2VersionRef,
    /// Digest of the complete signed StorageReceiptBody statement.
    pub receipt_digest: Hex32,
    /// Allocation-wide protection established before publication.
    pub hold: AllocationId,
}

/// ExeMem's durable trusted-time admission for one exact original log file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    /// Payer, database and never-reused transport generation.
    pub scope: Scope,
    /// Original signed stream range and exact file bytes.
    pub file: FileIdentity,
    /// Domain-separated canonical FileIdentity::id().
    pub file_id: Hex32,
    /// Permanent verified R2 log object.
    pub object: R2ObjectRef,
    /// The one bound publication slot, including its allocation identity.
    pub slot: SlotId,
    /// Stable attempt id retained unchanged through reply loss.
    pub request_id: Hex32,
    /// Permission class; proposals and published history remain distinct.
    pub purpose: PublicationPurpose,
    /// Trusted admission-decision time persisted before manifest delivery.
    pub admitted_at_upper_ms: U64,
    /// Applicable member grant end, exclusive; absent only for owner operations.
    pub admission_until_ms: Option<U64>,
    /// Sorted distinct original entry-grant statement hashes.
    pub original_grants: Vec<Hex32>,
    /// Sorted distinct grants permitting publication at admitted_at_upper_ms.
    pub current_grants: Vec<Hex32>,
    /// Sorted distinct protected file-blob versions and physical receipt commitments.
    pub b2: Vec<B2ReceiptCommitment>,
}

impl StatementBody for Publication {
    const DOMAIN: &'static str = "lastdb-r2-gossip-publication-v1";

    fn check(&self) -> Result<(), ContractError> {
        let lane = if self.purpose == PublicationPurpose::Proposal {
            Lane::Pending
        } else {
            Lane::Published
        };
        check_file_scope(&self.file, &self.scope, lane)?;
        self.slot.check()?;
        self.object.check()?;
        if self.file.id()? != self.file_id
            || self.slot.allocation.scope != self.scope
            || self.object.scope != self.scope
            || self.object.kind != R2ObjectKind::LogFile
            || self.object.sha256 != self.file.sha256
            || self.object.bytes != self.file.bytes
            || !self
                .object
                .key
                .starts_with(&UploadIntent::key_prefix(&self.slot))
            || self.request_id == Hex32::ZERO
        {
            return Err(ContractError::Invalid("publication.identity"));
        }
        check_hashes(&self.original_grants)?;
        check_hashes(&self.current_grants)?;
        let member = matches!(
            self.purpose,
            PublicationPurpose::Direct | PublicationPurpose::Proposal
        );
        if member != self.admission_until_ms.is_some()
            || (member && (self.original_grants.is_empty() || self.current_grants.is_empty()))
            || self
                .admission_until_ms
                .is_some_and(|end| self.admitted_at_upper_ms >= end)
        {
            return Err(ContractError::Invalid("publication.grants"));
        }
        if self.b2.len() > MAX_STORAGE_ITEMS {
            return Err(ContractError::Invalid("publication.b2"));
        }
        for commitment in &self.b2 {
            commitment.object.check()?;
            commitment.hold.check()?;
            if commitment.object.scope != self.scope
                || commitment.hold != self.slot.allocation
                || commitment.receipt_digest == Hex32::ZERO
            {
                return Err(ContractError::Invalid("publication.b2_scope"));
            }
        }
        if self
            .b2
            .windows(2)
            .any(|pair| blob_key(&pair[0].object) >= blob_key(&pair[1].object))
        {
            return Err(ContractError::Invalid("publication.b2_order"));
        }
        check_upload_budget(self, "publication.bytes")
    }
}

pub(crate) fn blob_key(object: &B2VersionRef) -> (Hex32, &str, &str) {
    (
        object.target_id,
        object.key.as_str(),
        object.version_id.as_str(),
    )
}

pub(crate) fn check_hashes(hashes: &[Hex32]) -> Result<(), ContractError> {
    if hashes.len() > MAX_SEEN_HASHES
        || hashes.contains(&Hex32::ZERO)
        || hashes.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(ContractError::Invalid("storage.hash_commitments"));
    }
    Ok(())
}
