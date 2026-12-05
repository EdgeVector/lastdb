//! Exact B2-version hold acquisition, release and deletion share the same CAS authority.

use serde::{Deserialize, Serialize};

use crate::{ContractError, Hex32, Scope, Signed, StatementBody, U64};

use super::{
    hash_json, AccountRecord, AllocationId, B2VersionRef, PhysicalObject, MAX_STORAGE_ITEMS,
};

/// Allocation protection never returns from released to active.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldState {
    /// Some retained or pre-publication references require these bytes.
    Active,
    /// Also used for absent planned acquisitions, fencing delayed workers.
    Released,
}

/// A bounded allocation-wide reference, not a non-idempotent reference count.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobHold {
    /// Immutable payer/database/transport/allocation identity.
    pub allocation: AllocationId,
    /// One-way protection decision.
    pub state: HoldState,
}

/// The owner decides retention; ExeMem executes this exact plan only against its named revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobRetirementPlan {
    /// Exact provider bytes/version, never a filename-only deletion.
    pub object: B2VersionRef,
    /// Revision that must have no active holds when retirement begins.
    pub expected_revision: U64,
    /// Stable owner cleanup operation identity.
    pub request_id: Hex32,
}

impl StatementBody for BlobRetirementPlan {
    const DOMAIN: &'static str = "lastdb-r2-gossip-blob-retirement-plan-v1";
    fn check(&self) -> Result<(), ContractError> {
        self.object.check()?;
        if self.request_id == Hex32::ZERO {
            return Err(ContractError::Invalid("blob.plan_request"));
        }
        Ok(())
    }
}

/// ExeMem attests physical deletion before an account credit can consume its charge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalRetirement {
    /// Exact charged provider identity.
    pub object: PhysicalObject,
    /// Canonical physical identity; independent of retries or refund sequence.
    pub credit_id: Hex32,
    /// Owner-authorized exact retirement decision.
    pub plan_digest: Hex32,
    /// Previously established physical charge/receipt.
    pub storage_receipt_digest: Hex32,
    /// Trusted final provider reconciliation time.
    pub deleted_at_ms: U64,
}

impl StatementBody for PhysicalRetirement {
    const DOMAIN: &'static str = "lastdb-r2-gossip-physical-retirement-v1";
    fn check(&self) -> Result<(), ContractError> {
        self.object.check()?;
        if self.credit_id != hash_json(b"lastdb-r2-charge-id-v1\0", &self.object)?
            || self.plan_digest == Hex32::ZERO
            || self.storage_receipt_digest == Hex32::ZERO
        {
            return Err(ContractError::Invalid("retirement.credit_id"));
        }
        Ok(())
    }
}

/// Physical deletion is irreversible. Unknown provider outcomes remain retiring.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlobLifecycle {
    /// New references may acquire allocation holds.
    Live,
    /// The hold/delete race has been won by this exact owner plan.
    Retiring {
        /// Exact owner-signed plan selected by the hold/delete CAS race.
        plan: Signed<BlobRetirementPlan>,
    },
    /// The exact physical version is reconciled as deleted.
    Deleted {
        /// Exact ExeMem physical-finality statement.
        receipt: Signed<PhysicalRetirement>,
    },
}

/// One key per exact B2 version, with same-key stale-acquisition rejection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobRecord {
    /// Immutable provider identity.
    pub object: B2VersionRef,
    /// Monotone CAS body revision.
    pub revision: U64,
    /// Old allocation ids at/below this boundary can never acquire a hold.
    pub retired_allocation_through: U64,
    /// Sorted by allocation generation, including unreaped release tombstones.
    pub holds: Vec<BlobHold>,
    /// Exact live/retiring/deleted state.
    pub lifecycle: BlobLifecycle,
}

impl BlobRecord {
    /// Validate identities, bounded tombstones and irreversible deletion bindings.
    pub fn check(&self) -> Result<(), ContractError> {
        self.object.check()?;
        if self.holds.len() > MAX_STORAGE_ITEMS {
            return Err(ContractError::Invalid("blob.holds"));
        }
        let mut previous = self.retired_allocation_through;
        for hold in &self.holds {
            hold.allocation.check()?;
            if hold.allocation.scope != self.object.scope || hold.allocation.generation <= previous
            {
                return Err(ContractError::Invalid("blob.hold_identity"));
            }
            previous = hold.allocation.generation;
        }
        if !matches!(self.lifecycle, BlobLifecycle::Live)
            && self
                .holds
                .iter()
                .any(|hold| hold.state == HoldState::Active)
        {
            return Err(ContractError::Invalid("blob.retiring_holds"));
        }
        match &self.lifecycle {
            BlobLifecycle::Retiring { plan } => {
                plan.digest()?;
                if plan.body.object != self.object {
                    return Err(ContractError::Invalid("blob.plan"));
                }
            }
            BlobLifecycle::Deleted { receipt } => {
                receipt.digest()?;
                if receipt.body.object != PhysicalObject::B2(self.object.clone()) {
                    return Err(ContractError::Invalid("blob.deletion"));
                }
            }
            BlobLifecycle::Live => {}
        }
        Ok(())
    }

    /// Structural predicate after independently verifying owner/issuer evidence.
    /// A fresh trusted account record supplies the maximum compactable generation.
    pub fn allows(&self, next: &Self, account: &AccountRecord) -> Result<bool, ContractError> {
        self.check()?;
        next.check()?;
        account.check()?;
        if self == next {
            return Ok(true);
        }
        if self.object != next.object
            || self.revision.get().checked_add(1) != Some(next.revision.get())
            || account.account_id != self.object.scope.account_id
            || account.epoch != self.object.scope.account_epoch
            || next.retired_allocation_through < self.retired_allocation_through
            || next.retired_allocation_through > account.retired_allocation_through
        {
            return Ok(false);
        }
        Ok(match (&self.lifecycle, &next.lifecycle) {
            (BlobLifecycle::Live, BlobLifecycle::Live) => holds_extend(self, next),
            (BlobLifecycle::Live, BlobLifecycle::Retiring { plan }) => {
                self.holds == next.holds
                    && self.retired_allocation_through == next.retired_allocation_through
                    && !self
                        .holds
                        .iter()
                        .any(|hold| hold.state == HoldState::Active)
                    && plan.body.expected_revision == self.revision
            }
            (BlobLifecycle::Retiring { plan }, BlobLifecycle::Deleted { receipt }) => {
                self.holds == next.holds
                    && self.retired_allocation_through == next.retired_allocation_through
                    && receipt.body.plan_digest == plan.digest()?
            }
            _ => false,
        })
    }
}

fn holds_extend(old: &BlobRecord, next: &BlobRecord) -> bool {
    for hold in &old.holds {
        let found = next
            .holds
            .iter()
            .find(|candidate| candidate.allocation == hold.allocation);
        match found {
            Some(candidate)
                if hold.state == HoldState::Released && candidate.state != HoldState::Released =>
            {
                return false
            }
            Some(_) => {}
            None if hold.state != HoldState::Released
                || hold.allocation.generation > next.retired_allocation_through =>
            {
                return false
            }
            None => {}
        }
    }
    true
}

/// Bind an owner- or issuer-signed payload to the caller's expected storage scope.
pub fn same_storage_scope(scope: &Scope, object: &PhysicalObject) -> bool {
    scope == object.scope()
}
