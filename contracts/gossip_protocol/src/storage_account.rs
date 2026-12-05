//! Account allocation/settlement/credit decisions share one account CAS key.

use serde::{Deserialize, Serialize};

use crate::{ContractError, Hex32, Lane, Scope, Signed, StreamRef, U64};

use super::{ChargeProof, PhysicalRetirement, MAX_STORAGE_ITEMS};

/// Account generations are monotone and never reused, including across databases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllocationId {
    /// Payer, database and transport generation.
    pub scope: Scope,
    /// Monotone account allocation number, independent of publication sequence.
    pub generation: U64,
}

impl AllocationId {
    /// Reject the unissued zero generation.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.generation.get() == 0 {
            return Err(ContractError::Invalid("allocation.generation"));
        }
        Ok(())
    }
}

/// Only maintenance allocations may consume already reserved maintenance bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "purpose", rename_all = "snake_case", deny_unknown_fields)]
pub enum AllocationPurpose {
    /// Normal storage cannot consume the maintenance reserve.
    Ordinary,
    /// One selector-reserved replacement snapshot.
    Snapshot {
        /// Rare selector attempt generation.
        snapshot_generation: U64,
    },
    /// Owner-authorized progress with no ordinary unpublished predecessor.
    Retention {
        /// Independent owner maintenance chain.
        maintenance_stream: StreamRef,
    },
}

impl AllocationPurpose {
    /// Whether allocation consumes previously reserved progress capacity.
    pub fn is_maintenance(&self) -> bool {
        !matches!(self, Self::Ordinary)
    }
}

/// The finite slots and their capacities are fixed before authorization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllocationSpec {
    /// Immutable account-generation binding.
    pub id: AllocationId,
    /// Stable allocation request identity.
    pub request_id: Hex32,
    /// Authenticated creator, retained so exact allocation lookup cannot impersonate another node.
    pub subject_node_key: crate::NodeKey,
    /// Normal or explicitly bounded maintenance use.
    pub purpose: AllocationPurpose,
    /// Complete finite slot set, by zero-based ordinal.
    pub slot_capacities: Vec<U64>,
    /// Exclusive end of new upload authorization; not a data-retention expiry.
    pub expires_at_ms: U64,
}

impl AllocationSpec {
    /// Validate finite capacities and database/purpose bindings.
    pub fn check(&self) -> Result<(), ContractError> {
        self.id.check()?;
        crate::auth::verifying_node_key(self.subject_node_key)?;
        if self.request_id == Hex32::ZERO
            || self.slot_capacities.is_empty()
            || self.slot_capacities.len() > MAX_STORAGE_ITEMS
            || self.slot_capacities.iter().any(|value| value.get() == 0)
        {
            return Err(ContractError::Invalid("allocation.slots"));
        }
        match &self.purpose {
            AllocationPurpose::Snapshot {
                snapshot_generation,
            } if snapshot_generation.get() == 0 => {
                return Err(ContractError::Invalid("allocation.snapshot_generation"));
            }
            AllocationPurpose::Retention { maintenance_stream }
                if maintenance_stream.database_id != self.id.scope.database_id
                    || maintenance_stream.lane != Lane::Published =>
            {
                return Err(ContractError::Invalid("allocation.maintenance_stream"));
            }
            _ => {}
        }
        if let AllocationPurpose::Retention { maintenance_stream } = &self.purpose {
            maintenance_stream.check()?;
        }
        self.capacity()?;
        Ok(())
    }

    /// Checked total; overflow is an error rather than spare capacity.
    pub fn capacity(&self) -> Result<u64, ContractError> {
        self.slot_capacities.iter().try_fold(0u64, |sum, value| {
            sum.checked_add(value.get())
                .ok_or(ContractError::Invalid("allocation.capacity_overflow"))
        })
    }
}

/// A settlement receipt is immutable; it never removes retained object charges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum AccountAllocationState {
    /// Capacity counts against allocated_bytes until settlement.
    Reserved,
    /// Charged physical objects remain separately committed until exact retirement.
    Settled {
        /// Actual physical bytes charged from this allocation.
        charged_bytes: U64,
        /// Immutable all-slots-terminal/provider-reconciliation receipt.
        settlement_digest: Hex32,
    },
}

/// An issued reservation retained until its generation can compact safely.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountAllocation {
    /// Original immutable finite reservation.
    pub spec: AllocationSpec,
    /// One-way settlement decision.
    pub state: AccountAllocationState,
}

/// One account CAS record. Reserve is INCLUDED in allocated_bytes, never added twice.
/// A payment downgrade may leave existing bytes over quota; only new allocations enforce quota.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountRecord {
    /// Opaque payer identity.
    pub account_id: Hex32,
    /// Account storage-control generation.
    pub epoch: Hex32,
    /// Monotone CAS body revision.
    pub revision: U64,
    /// Current entitlement; existing bytes may exceed it after a downgrade.
    pub quota_bytes: U64,
    /// Sum of outstanding charged-object ledger leaves.
    pub committed_bytes: U64,
    /// Outstanding reservation capacities plus the unassigned maintenance reserve.
    pub allocated_bytes: U64,
    /// Unassigned progress capacity, already included in allocated_bytes.
    pub maintenance_reserve_bytes: U64,
    /// Next never-used account allocation generation.
    pub next_generation: U64,
    /// Contiguous fully reconciled allocation prefix; never reopened by stale calls.
    pub retired_allocation_through: U64,
    /// Independent of allocation generations: old stored objects can be retired later.
    pub credited_through: U64,
    /// Latest exact applied credit statement, for a lost-reply replay.
    pub last_credit_digest: Option<Hex32>,
    /// Current sparse ledger root of uncredited physical charges; no historical log chain.
    pub charges_root: Hex32,
    /// Number of live charge leaves, including charges from compacted allocations.
    pub charged_object_count: U64,
    /// Consecutive issued suffix; removing an unsettled gap would free unspent capacity.
    pub allocations: Vec<AccountAllocation>,
}

impl AccountRecord {
    /// Validate bounded allocation suffix and exact reserved counters.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.account_id == Hex32::ZERO
            || self.epoch == Hex32::ZERO
            || self.charges_root == Hex32::ZERO
            || self.allocations.len() > MAX_STORAGE_ITEMS
            || self.next_generation.get() <= self.retired_allocation_through.get()
        {
            return Err(ContractError::Invalid("account.generations"));
        }
        let mut previous = self.retired_allocation_through.get();
        let mut reserved = self.maintenance_reserve_bytes.get();
        for allocation in &self.allocations {
            allocation.spec.check()?;
            let id = &allocation.spec.id;
            if id.scope.account_id != self.account_id
                || id.scope.account_epoch != self.epoch
                || previous.checked_add(1) != Some(id.generation.get())
                || id.generation.get() >= self.next_generation.get()
            {
                return Err(ContractError::Invalid("account.allocation_identity"));
            }
            previous = id.generation.get();
            let capacity = allocation.spec.capacity()?;
            match &allocation.state {
                AccountAllocationState::Reserved => {
                    reserved = reserved
                        .checked_add(capacity)
                        .ok_or(ContractError::Invalid("account.capacity_overflow"))?;
                }
                AccountAllocationState::Settled { charged_bytes, .. }
                    if charged_bytes.get() > capacity =>
                {
                    return Err(ContractError::Invalid("account.settlement"));
                }
                AccountAllocationState::Settled { .. } => {}
            }
        }
        if previous.checked_add(1) != Some(self.next_generation.get())
            || reserved != self.allocated_bytes.get()
            || (self.credited_through.get() == 0) != self.last_credit_digest.is_none()
            || self.last_credit_digest == Some(Hex32::ZERO)
            || (self.charged_object_count.get() == 0) != (self.committed_bytes.get() == 0)
            || (self.charged_object_count.get() == 0
                && self.charges_root != super::empty_charge_root())
        {
            return Err(ContractError::Invalid("account.counters"));
        }
        Ok(())
    }

    /// Pure capacity predicate. Payment/owner authorization is checked separately.
    pub fn can_allocate(&self, spec: &AllocationSpec, now_ms: U64) -> Result<bool, ContractError> {
        self.check()?;
        spec.check()?;
        if spec.id.scope.account_id != self.account_id
            || spec.id.scope.account_epoch != self.epoch
            || spec.id.generation != self.next_generation
            || now_ms.get() >= spec.expires_at_ms.get()
            || self.allocations.len() == MAX_STORAGE_ITEMS
        {
            return Ok(false);
        }
        let capacity = spec.capacity()?;
        let extra = if spec.purpose.is_maintenance() {
            if capacity > self.maintenance_reserve_bytes.get() {
                return Ok(false);
            }
            0
        } else {
            capacity
        };
        Ok(self
            .committed_bytes
            .get()
            .checked_add(self.allocated_bytes.get())
            .and_then(|value| value.checked_add(extra))
            .is_some_and(|value| value <= self.quota_bytes.get()))
    }

    /// Exact account CAS credit: consume a live charge leaf, so a new sequence cannot refund it twice.
    /// The caller must independently verify the ExeMem retirement signature/provider evidence.
    pub fn allows_credit(
        &self,
        next: &Self,
        sequence: U64,
        proof: &ChargeProof,
        retirement: &Signed<PhysicalRetirement>,
        restore_reserve: U64,
    ) -> Result<bool, ContractError> {
        self.check()?;
        next.check()?;
        let digest = retirement.digest()?;
        if self == next {
            return Ok(sequence == self.credited_through && self.last_credit_digest == Some(digest));
        }
        let Some(charge) = &proof.charge else {
            return Ok(false);
        };
        if proof.root()? != self.charges_root
            || proof.charge_id != retirement.body.credit_id
            || charge.object != retirement.body.object
            || charge.storage_receipt_digest != retirement.body.storage_receipt_digest
            || charge.object.scope().account_id != self.account_id
            || charge.object.scope().account_epoch != self.epoch
            || self.credited_through.get().checked_add(1) != Some(sequence.get())
            || restore_reserve.get() > charge.bytes().get()
        {
            return Ok(false);
        }
        let mut expected = self.clone();
        let Some(revision) = self.revision.get().checked_add(1) else {
            return Ok(false);
        };
        let Some(bytes) = self.committed_bytes.get().checked_sub(charge.bytes().get()) else {
            return Ok(false);
        };
        let Some(count) = self.charged_object_count.get().checked_sub(1) else {
            return Ok(false);
        };
        let Some(reserve) = self
            .maintenance_reserve_bytes
            .get()
            .checked_add(restore_reserve.get())
        else {
            return Ok(false);
        };
        let Some(allocated) = self
            .allocated_bytes
            .get()
            .checked_add(restore_reserve.get())
        else {
            return Ok(false);
        };
        expected.revision = revision.into();
        expected.committed_bytes = bytes.into();
        expected.charged_object_count = count.into();
        expected.maintenance_reserve_bytes = reserve.into();
        expected.allocated_bytes = allocated.into();
        expected.charges_root = proof.replaced_root(None)?;
        expected.credited_through = sequence;
        expected.last_credit_digest = Some(digest);
        Ok(expected == *next)
    }
}
