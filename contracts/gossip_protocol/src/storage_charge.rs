//! Bounded sparse charge-ledger proofs; one account CAS consumes each charged object once.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ContractError, Hex32, U64};

use super::PhysicalObject;

/// A live physical charge. A credit removes this leaf, not a bare byte counter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChargedObject {
    /// Permanent provider identity and exact charged length.
    pub object: PhysicalObject,
    /// Digest of the independently verified physical storage receipt.
    pub storage_receipt_digest: Hex32,
}

impl ChargedObject {
    /// Object-id keys are independent of refund requests and credit sequences.
    pub fn id(&self) -> Result<Hex32, ContractError> {
        self.object.check()?;
        if self.storage_receipt_digest == Hex32::ZERO {
            return Err(ContractError::Invalid("charge.storage_receipt"));
        }
        hash_json(b"lastdb-r2-charge-id-v1\0", &self.object)
    }

    /// Bytes that may be credited once after verified physical retirement.
    pub fn bytes(&self) -> U64 {
        self.object.bytes()
    }
}

/// A 256-level sparse Merkle proof, leaf-to-root, keyed by the charge-id bits MSB-first.
/// The runtime stores only the currently reachable ledger; old proof ancestry is not retained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChargeProof {
    /// Domain-separated physical identity, never a caller-selected refund id.
    pub charge_id: Hex32,
    /// None proves no outstanding charge; Some proves the exact live charge.
    pub charge: Option<ChargedObject>,
    /// Exactly 256 sibling hashes, starting at the leaf's sibling.
    pub siblings: Vec<Hex32>,
}

impl ChargeProof {
    /// Validate framing and calculate the account-root value this proof establishes.
    pub fn root(&self) -> Result<Hex32, ContractError> {
        if self.siblings.len() != 256 {
            return Err(ContractError::Invalid("charge.proof"));
        }
        if self
            .charge
            .as_ref()
            .is_some_and(|charge| charge.id().ok() != Some(self.charge_id))
        {
            return Err(ContractError::Invalid("charge.identity"));
        }
        let mut hash = leaf_hash(self.charge.as_ref())?;
        for (level, sibling) in self.siblings.iter().enumerate() {
            let bit = 255 - level;
            let right = self.charge_id.as_bytes()[bit / 8] & (1 << (7 - bit % 8)) != 0;
            hash = if right {
                branch_hash(*sibling, hash)
            } else {
                branch_hash(hash, *sibling)
            };
        }
        Ok(hash)
    }

    /// Replace only this leaf; the caller's CAS must still compare the old account root.
    pub fn replaced_root(&self, next: Option<ChargedObject>) -> Result<Hex32, ContractError> {
        let mut proof = self.clone();
        proof.charge = next;
        proof.root()
    }
}

/// Root of a ledger with no live charged objects.
#[must_use]
pub fn empty_charge_root() -> Hex32 {
    let mut hash = digest(b"lastdb-r2-charge-empty-v1\0");
    for _ in 0..256 {
        hash = branch_hash(hash, hash);
    }
    hash
}

fn leaf_hash(charge: Option<&ChargedObject>) -> Result<Hex32, ContractError> {
    match charge {
        Some(charge) => hash_json(b"lastdb-r2-charge-leaf-v1\0", charge),
        None => Ok(digest(b"lastdb-r2-charge-empty-v1\0")),
    }
}

fn branch_hash(left: Hex32, right: Hex32) -> Hex32 {
    let mut hash = Sha256::new();
    hash.update(b"lastdb-r2-charge-branch-v1\0");
    hash.update(left.as_bytes());
    hash.update(right.as_bytes());
    Hex32::from_bytes(hash.finalize().into())
}

pub(crate) fn hash_json<T: Serialize>(domain: &[u8], value: &T) -> Result<Hex32, ContractError> {
    let value = serde_json::to_value(value).map_err(|_| ContractError::Encoding)?;
    let bytes = app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(bytes);
    Ok(Hex32::from_bytes(hash.finalize().into()))
}

fn digest(bytes: &[u8]) -> Hex32 {
    Hex32::from_bytes(Sha256::digest(bytes).into())
}
