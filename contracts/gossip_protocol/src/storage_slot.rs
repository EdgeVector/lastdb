//! Exact preparation and multipart binding; clients never receive Complete/Abort credentials.

use super::{
    blob_key, check_key, check_opaque, check_upload_budget, AllocationId, B2VersionRef,
    MAX_STORAGE_ITEMS, MAX_UPLOAD_PARTS,
};
use crate::{ContractError, FileIdentity, Hex32, NodeKey, StatementBody, U64};
use serde::{Deserialize, Serialize};

/// Fixed ordinal inside an already reserved allocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotId {
    /// Payer/database/generation reservation.
    pub allocation: AllocationId,
    /// Zero-based index in AllocationSpec::slot_capacities.
    pub ordinal: U64,
}

impl SlotId {
    /// Check the generic limit; allocation membership must also be verified.
    pub fn check(&self) -> Result<(), ContractError> {
        self.allocation.check()?;
        if self.ordinal.get() >= MAX_STORAGE_ITEMS as u64 {
            return Err(ContractError::Invalid("slot.ordinal"));
        }
        Ok(())
    }
}

/// Physical role, independent of the original mutation transaction boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadPurpose {
    /// R2 original mutation envelopes.
    MutationLog,
    /// R2 native snapshot pack, excluding file blobs.
    SnapshotPack,
    /// R2 snapshot manifest or anchor.
    SnapshotMetadata,
    /// B2 encrypted file-blob payload.
    FileBlob,
}

/// Both providers use service-owned multipart lifecycle, including one-part small files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultipartProvider {
    /// R2 mutation/snapshot objects.
    R2,
    /// B2 file blobs.
    B2,
}

/// Persist before provider initiation. Bounded ambiguous initiations may create empty uploads.
/// Slot CAS selects one id before credentials; unselected ids never receive parts/completion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadIntent {
    /// Fixed paid reservation.
    pub id: SlotId,
    /// Authenticated creator; expired reconciliation remains scoped to this exact subject.
    pub subject_node_key: NodeKey,
    /// Stable prepare request identity.
    pub request_id: Hex32,
    /// Stable intent/reconciliation identity, not a provider idempotency guarantee.
    pub initiation_id: Hex32,
    /// Bound on service initiation attempts and orphan metadata within the owned key.
    pub max_initiation_attempts: U64,
    /// Enforced provider/purpose role.
    pub purpose: UploadPurpose,
    /// Configured provider target, not a peer-supplied hostname.
    pub target_id: Hex32,
    /// Attempt-scoped permanent key, unique to this allocation/slot.
    pub key: String,
    /// Exact complete ciphertext digest, not a multipart ETag.
    pub sha256: Hex32,
    /// Exact complete byte length.
    pub bytes: U64,
    /// Client-computed ordered part lengths/digests, signed before provider initiation.
    pub parts: Vec<UploadPart>,
    /// Maximum issued part-credential expiry.
    pub authorizations_not_after_ms: U64,
    /// Required only for mutation-log upload.
    pub file: Option<FileIdentity>,
}

impl UploadIntent {
    /// Canonical attempt namespace; stable file/commit identities are separate.
    #[must_use]
    pub fn key_prefix(id: &SlotId) -> String {
        let scope = id.allocation.scope;
        format!(
            "objects/{}/{}/{}/{}/attempts/{}/{}/",
            scope.account_id,
            scope.account_epoch,
            scope.database_id,
            scope.epoch,
            id.allocation.generation,
            id.ordinal
        )
    }

    /// Validate immutable intent before initiation or any part credentials.
    pub fn check(&self) -> Result<(), ContractError> {
        self.id.check()?;
        check_key(&self.key)?;
        if !self.key.starts_with(&Self::key_prefix(&self.id))
            || self.bytes.get() == 0
            || self.request_id == Hex32::ZERO
            || self.subject_node_key == Hex32::ZERO
            || self.initiation_id == Hex32::ZERO
            || self.target_id == Hex32::ZERO
            || self.sha256 == Hex32::ZERO
            || self.max_initiation_attempts.get() == 0
            || self.max_initiation_attempts.get() > 8
            || (self.purpose == UploadPurpose::MutationLog) != self.file.is_some()
        {
            return Err(ContractError::Invalid("slot.intent"));
        }
        if let Some(file) = &self.file {
            file.check()?;
            if file.stream.database_id != self.id.allocation.scope.database_id
                || file.stream.node_key != self.subject_node_key
                || file.sha256 != self.sha256
                || file.bytes != self.bytes
            {
                return Err(ContractError::Invalid("slot.file_identity"));
            }
        }
        self.check_parts()?;
        check_upload_budget(self, "slot.intent_bytes")
    }

    fn check_parts(&self) -> Result<(), ContractError> {
        if self.parts.is_empty() || self.parts.len() > MAX_UPLOAD_PARTS {
            return Err(ContractError::Invalid("multipart.parts"));
        }
        let mut bytes = 0u64;
        for (index, part) in self.parts.iter().enumerate() {
            if part.number.get() != index as u64 + 1
                || part.bytes.get() == 0
                || part.sha256 == Hex32::ZERO
            {
                return Err(ContractError::Invalid("multipart.part"));
            }
            bytes = bytes
                .checked_add(part.bytes.get())
                .ok_or(ContractError::Invalid("multipart.bytes"))?;
        }
        if bytes != self.bytes.get()
            || (self.parts.len() == 1
                && self
                    .parts
                    .first()
                    .is_some_and(|part| part.sha256 != self.sha256))
        {
            return Err(ContractError::Invalid("multipart.bytes_or_digest"));
        }
        Ok(())
    }
}

/// One exact numbered part, not an unrestricted whole-object URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadPart {
    /// Consecutive part number, starting at one.
    pub number: U64,
    /// Exact authorized length.
    pub bytes: U64,
    /// Part digest enforced/verified by the separately qualified adapter.
    pub sha256: Hex32,
}

/// The selected persisted multipart operation; only ExeMem completes or aborts it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartPlan {
    /// Provider contract; R2 and B2 are qualified separately.
    pub provider: MultipartProvider,
    /// Selected upload id, immutable once any credentials can be issued.
    pub upload_id: String,
    /// Exact layout, including one-part small-object uploads.
    pub parts: Vec<UploadPart>,
}

/// Fully bound intent. Preparing slots cannot issue credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotClaim {
    /// Immutable pre-initiation identity.
    pub intent: UploadIntent,
    /// Mandatory for every node-uploaded object, including one-part R2 logs.
    pub multipart: MultipartPlan,
    /// Complete dependency plan, bound by slot CAS before hold acquisition.
    pub b2_plan: Option<Vec<B2VersionRef>>,
}

impl SlotClaim {
    /// Verify fixed provider/part bindings and bounded immutable dependency plan.
    /// Mutation-log admission also requires the LastDB producer's complete future
    /// Publication and signed-terminal-reply size preflight before provider side effects
    /// or B2 holds. Future adapters must enforce that evidence; this shape check is
    /// not admission proof. See the protocol guide's storage preconditions.
    pub fn check(&self) -> Result<(), ContractError> {
        self.intent.check()?;
        if let Some(plan) = &self.b2_plan {
            if plan.len() > MAX_STORAGE_ITEMS
                || plan.windows(2).any(|p| blob_key(&p[0]) >= blob_key(&p[1]))
            {
                return Err(ContractError::Invalid("slot.b2_plan"));
            }
            for object in plan {
                object.check()?;
                if object.scope != self.intent.id.allocation.scope {
                    return Err(ContractError::Invalid("slot.b2_scope"));
                }
            }
        }
        self.check_multipart(&self.multipart)?;
        check_upload_budget(self, "slot.claim_bytes")
    }

    fn check_multipart(&self, plan: &MultipartPlan) -> Result<(), ContractError> {
        let expected = if self.intent.purpose == UploadPurpose::FileBlob {
            MultipartProvider::B2
        } else {
            MultipartProvider::R2
        };
        if plan.provider != expected || plan.parts != self.intent.parts {
            return Err(ContractError::Invalid("slot.multipart"));
        }
        check_opaque(&plan.upload_id, "multipart.upload_id")?;
        Ok(())
    }
}

/// Final provider outcome, never inferred from expiry plus a negative object read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultipartFinality {
    /// Preparing never selected an id or issued credentials; empty orphans are bounded/cleaned.
    NoCredentialsIssued,
    /// The selected exact upload is definitively aborted.
    Aborted,
    /// Completion won; the exact completed object was subsequently retired.
    CompletedAndRetired,
}

/// Signed terminal reconciliation. Unknown operations remain reserved, without replacement ids.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadCleanup {
    /// Exact abandoned slot.
    pub slot: SlotId,
    /// Stable intent and scoped initiation-reconciliation identity.
    pub initiation_id: Hex32,
    /// Exact intended ciphertext digest.
    pub upload_sha256: Hex32,
    /// Qualified provider.
    pub provider: MultipartProvider,
    /// Selected id; absent only when preparing never issued credentials.
    pub upload_id: Option<String>,
    /// Final reconciled outcome.
    pub finality: MultipartFinality,
    /// Maximum issued part-credential expiry.
    pub authorizations_not_after_ms: U64,
    /// Trusted provider reconciliation time, not a timeout timestamp.
    pub reconciled_at_lower_ms: U64,
    /// Commitment to terminal operations and orphan/version cleanup.
    pub reconciliation_digest: Hex32,
}

impl StatementBody for UploadCleanup {
    const DOMAIN: &'static str = "lastdb-r2-gossip-upload-cleanup-v1";
    fn check(&self) -> Result<(), ContractError> {
        self.slot.check()?;
        if self.reconciled_at_lower_ms < self.authorizations_not_after_ms
            || (self.finality == MultipartFinality::NoCredentialsIssued) != self.upload_id.is_none()
            || self.initiation_id == Hex32::ZERO
            || self.upload_sha256 == Hex32::ZERO
            || self.reconciliation_digest == Hex32::ZERO
        {
            return Err(ContractError::Invalid("cleanup.finality"));
        }
        if let Some(id) = &self.upload_id {
            check_opaque(id, "cleanup.upload_id")?;
        }
        Ok(())
    }
}
