//! Slot decisions serialize publication, abandonment and selected multipart-id binding.

use super::{
    MultipartFinality, MultipartProvider, PhysicalObject, Publication, R2ObjectKind, SlotClaim,
    SlotId, StorageReceiptBody, UploadCleanup, UploadIntent, UploadPurpose,
};
use crate::{ContractError, Signed, U64};
use serde::{Deserialize, Serialize};

/// Terminal decisions never return to preparing/claimed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlotState {
    /// Durable intent before bounded service initiation/reconciliation; no part credentials.
    Preparing {
        /// Scoped operation; empty ambiguous initiations consume its bounded metadata budget.
        intent: UploadIntent,
        /// Persist one increment before each bounded non-idempotent provider initiation.
        attempts_started: U64,
    },
    /// One id is selected by slot CAS before any part credentials.
    Claimed {
        /// Immutable operation and dependency plan.
        claim: SlotClaim,
    },
    /// Durable trusted-time decision; delivery may still need reconciliation.
    Published {
        /// Exact protected operation.
        claim: SlotClaim,
        /// Exact signed publication, never replaced after a lost reply.
        manifest: Box<Signed<Publication>>,
    },
    /// Physical B2/snapshot storage, not mutation publication.
    Stored {
        /// Exact completed operation.
        claim: SlotClaim,
        /// Physical storage attestation.
        receipt: Box<Signed<StorageReceiptBody>>,
    },
    /// Also created at absent fixed keys to defeat delayed first preparation.
    Abandoned {
        /// Present if abandonment beat multipart-id selection.
        preparing: Option<Box<UploadIntent>>,
        /// Present if one id was already bound.
        claim: Option<Box<SlotClaim>>,
        /// Terminal reconciliation, required before refund/rebind of an attempt.
        cleanup: Option<Box<Signed<UploadCleanup>>>,
    },
}

/// Sole authority for an upload's publication-versus-abandonment race.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotRecord {
    /// Fixed paid allocation slot.
    pub id: SlotId,
    /// Monotone body revision, alongside opaque provider ETag.
    pub revision: U64,
    /// Durable decision and evidence.
    pub state: SlotState,
}

impl SlotRecord {
    /// Shape checks do not establish issuer trust, causal validity or provider finality.
    pub fn check(&self) -> Result<(), ContractError> {
        self.id.check()?;
        match &self.state {
            SlotState::Preparing {
                intent,
                attempts_started,
            } => {
                self.check_intent(intent)?;
                if *attempts_started > intent.max_initiation_attempts {
                    return Err(ContractError::Invalid("slot.initiation_attempts"));
                }
                Ok(())
            }
            SlotState::Claimed { claim } => self.check_claim(claim),
            SlotState::Published { claim, manifest } => self.check_publication(claim, manifest),
            SlotState::Stored { claim, receipt } => self.check_storage(claim, receipt),
            SlotState::Abandoned {
                preparing,
                claim,
                cleanup,
            } => self.check_abandoned(preparing.as_deref(), claim.as_deref(), cleanup.as_deref()),
        }
    }

    fn check_intent(&self, intent: &UploadIntent) -> Result<(), ContractError> {
        intent.check()?;
        if intent.id != self.id {
            return Err(ContractError::Invalid("slot.intent_id"));
        }
        Ok(())
    }

    fn check_claim(&self, claim: &SlotClaim) -> Result<(), ContractError> {
        claim.check()?;
        self.check_intent(&claim.intent)
    }

    fn check_publication(
        &self,
        claim: &SlotClaim,
        manifest: &Signed<Publication>,
    ) -> Result<(), ContractError> {
        self.check_claim(claim)?;
        manifest.digest()?;
        let intent = &claim.intent;
        let plan: Vec<_> = manifest
            .body
            .b2
            .iter()
            .map(|item| item.object.clone())
            .collect();
        if intent.file.as_ref() != Some(&manifest.body.file)
            || manifest.body.slot != self.id
            || manifest.body.request_id != intent.request_id
            || manifest.body.object.key != intent.key
            || manifest.body.object.target_id != intent.target_id
            || claim.b2_plan.as_ref() != Some(&plan)
        {
            return Err(ContractError::Invalid("slot.publication"));
        }
        Ok(())
    }

    fn check_storage(
        &self,
        claim: &SlotClaim,
        receipt: &Signed<StorageReceiptBody>,
    ) -> Result<(), ContractError> {
        self.check_claim(claim)?;
        receipt.digest()?;
        let intent = &claim.intent;
        let correct = match &receipt.body.object {
            PhysicalObject::B2(object) => {
                intent.purpose == UploadPurpose::FileBlob
                    && object.target_id == intent.target_id
                    && object.key == intent.key
                    && object.sha256 == intent.sha256
            }
            PhysicalObject::R2(object) => {
                object.target_id == intent.target_id
                    && object.key == intent.key
                    && object.sha256 == intent.sha256
                    && matches!(
                        (intent.purpose, object.kind),
                        (UploadPurpose::SnapshotPack, R2ObjectKind::SnapshotPack)
                            | (
                                UploadPurpose::SnapshotMetadata,
                                R2ObjectKind::SnapshotManifest | R2ObjectKind::CheckpointAnchor
                            )
                    )
            }
        };
        if receipt.body.slot != self.id || receipt.body.object.bytes() != intent.bytes || !correct {
            return Err(ContractError::Invalid("slot.storage_receipt"));
        }
        Ok(())
    }

    fn check_abandoned(
        &self,
        preparing: Option<&UploadIntent>,
        claim: Option<&SlotClaim>,
        cleanup: Option<&Signed<UploadCleanup>>,
    ) -> Result<(), ContractError> {
        if preparing.is_some() && claim.is_some() {
            return Err(ContractError::Invalid("slot.abandoned"));
        }
        if let Some(intent) = preparing {
            self.check_intent(intent)?;
        }
        if let Some(claim) = claim {
            self.check_claim(claim)?;
        }
        let Some(cleanup) = cleanup else {
            return Ok(());
        };
        cleanup.digest()?;
        let intent = claim
            .map(|claim| &claim.intent)
            .or(preparing)
            .ok_or(ContractError::Invalid("slot.cleanup_intent"))?;
        let provider = if intent.purpose == UploadPurpose::FileBlob {
            MultipartProvider::B2
        } else {
            MultipartProvider::R2
        };
        if cleanup.body.slot != self.id
            || cleanup.body.initiation_id != intent.initiation_id
            || cleanup.body.provider != provider
            || cleanup.body.upload_sha256 != intent.sha256
            || cleanup.body.authorizations_not_after_ms != intent.authorizations_not_after_ms
        {
            return Err(ContractError::Invalid("slot.cleanup"));
        }
        match claim.map(|claim| &claim.multipart) {
            Some(plan)
                if cleanup.body.upload_id.as_ref() == Some(&plan.upload_id)
                    && cleanup.body.finality != MultipartFinality::NoCredentialsIssued =>
            {
                Ok(())
            }
            None if preparing.is_some()
                && cleanup.body.finality == MultipartFinality::NoCredentialsIssued =>
            {
                Ok(())
            }
            _ => Err(ContractError::Invalid("slot.cleanup_operation")),
        }
    }

    /// Runtime must also CAS this exact old key/ETag and verify external authorization.
    pub fn allows(&self, next: &Self) -> Result<bool, ContractError> {
        self.check()?;
        next.check()?;
        if self == next {
            return Ok(true);
        }
        if self.id != next.id || self.revision.get().checked_add(1) != Some(next.revision.get()) {
            return Ok(false);
        }
        Ok(match (&self.state, &next.state) {
            (
                SlotState::Preparing {
                    intent,
                    attempts_started,
                },
                SlotState::Claimed { claim },
            ) => attempts_started.get() > 0 && *intent == claim.intent,
            (
                SlotState::Preparing {
                    intent,
                    attempts_started,
                },
                SlotState::Preparing {
                    intent: new,
                    attempts_started: count,
                },
            ) => intent == new && attempts_started.get().checked_add(1) == Some(count.get()),
            (
                SlotState::Preparing { intent, .. },
                SlotState::Abandoned {
                    preparing: Some(next),
                    claim: None,
                    ..
                },
            ) => intent == next.as_ref(),
            (SlotState::Claimed { claim: old }, SlotState::Claimed { claim: new }) => {
                let mut expected = old.clone();
                if old.b2_plan.is_none() {
                    expected.b2_plan = new.b2_plan.clone();
                }
                expected == *new
            }
            (
                SlotState::Claimed { claim: old },
                SlotState::Published { claim, .. } | SlotState::Stored { claim, .. },
            ) => old == claim,
            (
                SlotState::Claimed { claim: old },
                SlotState::Abandoned {
                    preparing: None,
                    claim: Some(claim),
                    ..
                },
            ) => old == claim.as_ref(),
            (
                SlotState::Abandoned {
                    preparing: old_intent,
                    claim: old_claim,
                    cleanup: None,
                },
                SlotState::Abandoned {
                    preparing,
                    claim,
                    cleanup: Some(_),
                },
            ) => old_intent == preparing && old_claim == claim,
            _ => false,
        })
    }
}
