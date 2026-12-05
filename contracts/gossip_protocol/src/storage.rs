//! R2/B2 storage identities and the single-key control authorities. No I/O.

use serde::{Deserialize, Serialize};

use crate::{ContractError, FileIdentity, Hex32, Lane, Scope, StatementBody, U64};

#[path = "storage_account.rs"]
mod account;
#[path = "storage_binding.rs"]
mod binding;
#[path = "storage_blob.rs"]
mod blob;
#[path = "storage_charge.rs"]
mod charge;
#[path = "storage_publication.rs"]
mod publication;
#[path = "storage_slot.rs"]
mod slot;
#[path = "storage_slot_state.rs"]
mod slot_state;

pub use account::*;
pub use binding::*;
pub use blob::*;
pub use charge::*;
pub use publication::*;
pub use slot::*;
pub use slot_state::*;

/// Maximum members of one bounded storage plan or control record.
pub const MAX_STORAGE_ITEMS: usize = 256;
/// Maximum client-committed parts in a v1 multipart upload, including one-part objects.
pub const MAX_UPLOAD_PARTS: usize = 256;
/// Canonical intent/claim/publication body cap, leaving room inside a one-MiB reply.
pub const MAX_UPLOAD_PLAN_BYTES: usize = 256 * 1024;
/// R2's object-key limit, in UTF-8 bytes; keys are relative, never URLs.
pub const MAX_OBJECT_KEY_BYTES: usize = 1024;

/// R2 contains database material and metadata, never file-blob payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum R2ObjectKind {
    /// Original signed mutation envelopes.
    LogFile,
    /// ExeMem's immutable publication proof.
    CommitManifest,
    /// Native encrypted database material, excluding file blobs.
    SnapshotPack,
    /// Owner-authorized snapshot inventory.
    SnapshotManifest,
    /// Bounded verification roots replacing old ancestry.
    CheckpointAnchor,
    /// Durable allocation, slot and cleanup metadata.
    ControlRecord,
}

/// Permanent identity of one immutable R2 object. An ETag is not its digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct R2ObjectRef {
    /// Account/database/transport-generation boundary.
    pub scope: Scope,
    /// Configured provider target, not a caller-supplied hostname.
    pub target_id: Hex32,
    /// Permanent relative object key.
    pub key: String,
    /// SHA-256 of the exact stored bytes.
    pub sha256: Hex32,
    /// Exact physical byte count.
    pub bytes: U64,
    /// Storage role; file-blob bytes are deliberately absent.
    pub kind: R2ObjectKind,
}

impl R2ObjectRef {
    /// Validate permanent-key framing and nonempty storage.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        check_key(&self.key)?;
        if self.bytes.get() == 0 || self.target_id == Hex32::ZERO || self.sha256 == Hex32::ZERO {
            return Err(ContractError::Invalid("r2.bytes"));
        }
        Ok(())
    }
}

/// One exact B2 file-blob version. Names alone do not identify billed bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct B2VersionRef {
    /// Account/database/transport-generation boundary.
    pub scope: Scope,
    /// Configured B2 target.
    pub target_id: Hex32,
    /// Permanent object name.
    pub key: String,
    /// Exact provider version, including retry-version identity.
    pub version_id: String,
    /// Declared ciphertext identity, verified by the qualified provider adapter.
    pub sha256: Hex32,
    /// Exact physical byte count of this version.
    pub bytes: U64,
}

impl B2VersionRef {
    /// Validate key/version framing and nonempty storage.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        check_key(&self.key)?;
        check_opaque(&self.version_id, "b2.version_id")?;
        if self.bytes.get() == 0 || self.target_id == Hex32::ZERO || self.sha256 == Hex32::ZERO {
            return Err(ContractError::Invalid("b2.bytes"));
        }
        Ok(())
    }
}

/// Object identity used by exact retirement and accounting receipts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "provider",
    content = "object",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum PhysicalObject {
    /// An exact R2 immutable object.
    R2(R2ObjectRef),
    /// An exact B2 file-blob version.
    B2(B2VersionRef),
}

impl PhysicalObject {
    /// Validate the selected provider identity.
    pub fn check(&self) -> Result<(), ContractError> {
        match self {
            Self::R2(object) if object.kind == R2ObjectKind::ControlRecord => {
                Err(ContractError::Invalid("physical.mutable_control"))
            }
            Self::R2(object) => object.check(),
            Self::B2(object) => object.check(),
        }
    }

    /// Common authorization scope.
    pub fn scope(&self) -> &Scope {
        match self {
            Self::R2(object) => &object.scope,
            Self::B2(object) => &object.scope,
        }
    }

    /// Bytes charged or credited once for this physical identity.
    pub fn bytes(&self) -> U64 {
        match self {
            Self::R2(object) => object.bytes,
            Self::B2(object) => object.bytes,
        }
    }
}

/// ExeMem attests verified physical storage, not decrypted record semantics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageReceiptBody {
    /// The slot that paid for the stored object.
    pub slot: SlotId,
    /// Permanent verified identity, never an expiring URL.
    pub object: PhysicalObject,
    /// Trusted server time of physical verification.
    pub verified_at_ms: U64,
}

/// Validate that a log identity belongs to the storage scope and declared lane.
pub(crate) fn check_file_scope(
    file: &FileIdentity,
    scope: &Scope,
    lane: Lane,
) -> Result<(), ContractError> {
    file.check()?;
    scope.check()?;
    if file.stream.database_id != scope.database_id || file.stream.lane != lane {
        return Err(ContractError::Invalid("file.scope"));
    }
    Ok(())
}

impl StatementBody for StorageReceiptBody {
    const DOMAIN: &'static str = "lastdb-r2-gossip-storage-receipt-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.slot.check()?;
        self.object.check()?;
        if self.object.scope() != &self.slot.allocation.scope {
            return Err(ContractError::Invalid("storage.scope"));
        }
        Ok(())
    }
}

pub(crate) fn check_key(key: &str) -> Result<(), ContractError> {
    if key.is_empty()
        || key.len() > MAX_OBJECT_KEY_BYTES
        || key.starts_with('/')
        || key.contains("://")
        || key.chars().any(char::is_control)
        || key
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(ContractError::Invalid("object.key"));
    }
    Ok(())
}

pub(crate) fn check_opaque(value: &str, field: &'static str) -> Result<(), ContractError> {
    if value.is_empty() || value.len() > MAX_OBJECT_KEY_BYTES || value.chars().any(char::is_control)
    {
        return Err(ContractError::Invalid(field));
    }
    Ok(())
}

pub(crate) fn check_upload_budget<T: Serialize>(
    value: &T,
    field: &'static str,
) -> Result<(), ContractError> {
    let value = serde_json::to_value(value).map_err(|_| ContractError::Encoding)?;
    let bytes = app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
    if bytes.len() > MAX_UPLOAD_PLAN_BYTES {
        return Err(ContractError::Invalid(field));
    }
    Ok(())
}
