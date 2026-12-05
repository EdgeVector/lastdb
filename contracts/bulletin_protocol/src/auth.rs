//! Offline capability verification. Issuance, payment checks and clocks belong to the adapter.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::{
    Actor, ContractError, Id, Scope, Signed, Slot, StatementBody, MAX_ITEMS, MAX_LEASE_MS, U64,
};

/// Issuer-attested finite board access under an already approved owner policy and payment grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    /// Exact service, account and board generations; never an unrestricted bearer namespace.
    pub scope: Scope,
    /// App and signing identity that must sign each operation using this lease.
    pub subject: Actor,
    /// Authorized recipient encryption-key identity, not a secret encryption key.
    pub recipient_key: Id,
    /// Read access to this board; write access alone does not imply read access.
    pub read: bool,
    /// Sorted unique preallocated writer slots; an empty list is valid only for a reader.
    pub write_slots: Vec<Slot>,
    /// Inclusive service-clock beginning of this capability.
    pub not_before_ms: U64,
    /// Exclusive service-clock end, at most the maximum lease lifetime after its beginning.
    pub not_after_ms: U64,
    /// Exact policy attested by the issuer; the board does not interpret application contents.
    pub policy_hash: Id,
}

impl StatementBody for Lease {
    const DOMAIN: &'static str = "exemem-bulletin-lease-v1";
    const MAX_BYTES: usize = 16 * 1024;

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.subject.check()?;
        self.recipient_key.check()?;
        self.policy_hash.check()?;
        if (!self.read && self.write_slots.is_empty())
            || self.write_slots.len() > MAX_ITEMS
            || !self.write_slots.windows(2).all(|slots| slots[0] < slots[1])
            || self
                .not_after_ms
                .get()
                .checked_sub(self.not_before_ms.get())
                .is_none_or(|duration| duration == 0 || duration > MAX_LEASE_MS)
        {
            return Err(ContractError::Invalid("lease.permissions_or_lifetime"));
        }
        for slot in &self.write_slots {
            slot.check()?;
        }
        Ok(())
    }
}

impl Lease {
    /// Enforce a caller-supplied trusted service time without consulting any clock or database.
    pub fn check_at(&self, now_ms: U64) -> Result<(), ContractError> {
        self.check()?;
        if now_ms < self.not_before_ms || now_ms >= self.not_after_ms {
            return Err(ContractError::Invalid("lease.inactive"));
        }
        Ok(())
    }

    /// Whether this capability names the exact preallocated slot generation.
    #[must_use]
    pub fn allows_write(&self, slot: &Slot) -> bool {
        self.write_slots.binary_search(slot).is_ok()
    }
}

/// Verify the configured issuer, exact target and exclusive expiry before trusting a lease.
pub fn verify_lease(
    lease: &Signed<Lease>,
    issuer: &VerifyingKey,
    expected_scope: &Scope,
    expected_subject: &Actor,
    now_ms: U64,
) -> Result<(), ContractError> {
    lease.verify(issuer)?;
    if lease.body.scope != *expected_scope || lease.body.subject != *expected_subject {
        return Err(ContractError::Invalid("lease.target"));
    }
    lease.body.check_at(now_ms)
}
