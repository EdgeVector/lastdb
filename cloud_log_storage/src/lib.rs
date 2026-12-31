//! Storage contract for direct R2 sync v1. No network, clock, randomness, or provider API.
//! It does not extend or change any relay route. Consumers still verify signed log
//! frames, the applied chain, and capture the store only at completed bundle boundaries.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod bundle;
mod clear;
mod create;
#[cfg(feature = "node")]
mod crypto;
pub mod directory;
mod grant;
mod location;
mod objects;
mod stream_end;
mod write;
mod write_answer;
pub use bundle::{
    decode_bundle, decode_overlapping_bundle, BundleCursor, BundleIndex, DecodedBundle,
    FIRST_BUNDLE_INDEX,
};
pub use clear::{
    CloudLogDrop, CloudLogDropped, CloudLogList, CloudLogListed, StoredObject, CLOUD_LOG_DROP_PATH,
    CLOUD_LOG_LIST_PATH, MAX_CLOUD_LOG_DROP,
};
pub use create::{CloudLogCreate, CloudLogCreated, CLOUD_LOG_CREATE_PATH};
#[cfg(feature = "node")]
pub use crypto::{
    open_object, owner_locator, seal_object, sign_metadata, snapshot_file_id, verify_metadata,
    verify_metadata_declared,
};
pub use grant::{GrantRegistration, GrantRole};
pub use location::{
    CloudLogLocation, CloudLogLocationRequest, CloudLogPrefixActivate, CloudLogPrefixActivated,
    CloudLogPrefixDrop, SnapshotPlace, CLOUD_LOG_LOCATION_PATH, CLOUD_LOG_PREFIX_ACTIVATE_PATH,
    CLOUD_LOG_PREFIX_DROP_PATH, PREFIX_ROTATED_FIELD,
};
pub use objects::{
    DirectSnapshotManifest, LatestSnapshot, OwnedDatabase, OwnerInventory, RegisteredStream,
    SnapshotCursor, StreamRegistry,
};
pub use stream_end::{stream_end_key, StreamEnd, STREAM_END_LIMIT};

pub use write::{
    CloudLogAnswer, CloudLogPut, WriteBegin, WriteCondition, WriteReceipt, WriteTarget,
    CLOUD_LOG_PUT_PATH,
};
pub use write_answer::{WriteBeginAnswer, WriteCommitAnswer};

/// Routes retained only for the isolated singleton proof configuration.
pub mod legacy_proof {
    pub use crate::write::{WriteCommit, WRITE_BEGIN_PATH, WRITE_COMMIT_PATH};
    pub use crate::write_answer::{WriteBeginAnswer, WriteCommitAnswer};
}

use relay_protocol::is_hex64;

const PREFIX: &str = "r2-sync/v1";

fn hex(value: &str) -> Result<&str, String> {
    if is_hex64(value) {
        Ok(value)
    } else {
        Err("direct R2 identifier must be 64 lowercase hex characters".into())
    }
}

fn nonzero(value: u64) -> Result<(), String> {
    if value == 0 {
        return Err("direct R2 position or revision is zero".into());
    }
    Ok(())
}

/// A canonical storage key. The inner string is only built by the typed constructors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// Entry point for a node recovered from its private key.
    ///
    /// # Errors
    /// Refuses a malformed owner locator.
    pub fn owner_inventory(owner: &str) -> Result<Self, String> {
        Ok(Self(format!("{PREFIX}/o/{}/inventory", hex(owner)?)))
    }

    /// Immutable encrypted discovery evidence consumed by the service.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn evidence(owner: &str, database: &str, event_id: &str) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/facts/{}",
            Self::database(owner, database)?,
            hex(event_id)?
        )))
    }

    /// Snapshot pointer. Ordinary mutation bundles must not update it.
    ///
    /// # Errors
    /// Refuses malformed owner or database identifiers.
    pub fn latest(owner: &str, database: &str) -> Result<Self, String> {
        Ok(Self(format!("{}/latest", Self::database(owner, database)?)))
    }

    /// Stream registry. Ordinary mutation bundles must not update it.
    ///
    /// # Errors
    /// Refuses malformed owner or database identifiers.
    pub fn streams(owner: &str, database: &str) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/streams",
            Self::database(owner, database)?
        )))
    }

    /// Owner-signed grant index the relay folds without opening sealed bundles.
    ///
    /// # Errors
    /// Refuses malformed owner or database identifiers.
    pub fn grants(owner: &str, database: &str) -> Result<Self, String> {
        Ok(Self(format!("{}/grants", Self::database(owner, database)?)))
    }

    /// Immutable manifest named by a candidate ID, not its ciphertext hash.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn snapshot_manifest(
        owner: &str,
        database: &str,
        generation: &str,
        candidate_id: &str,
    ) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/g/{}/snapshot/manifests/{}",
            Self::database(owner, database)?,
            hex(generation)?,
            hex(candidate_id)?
        )))
    }

    /// Immutable snapshot file by its opaque ID from the node-side `snapshot_file_id`.
    /// The plaintext SHA-256 stays in encrypted metadata.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn snapshot_file(
        owner: &str,
        database: &str,
        generation: &str,
        file_id: &str,
    ) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/g/{}/snapshot/files/{}",
            Self::database(owner, database)?,
            hex(generation)?,
            hex(file_id)?
        )))
    }

    /// Immutable file of one writer at its consecutive file index. Each signed entry in it
    /// says whether it is a direct write or a proposal, and readers check it against the grants.
    ///
    /// # Errors
    /// Refuses malformed identifiers. The file index is already validated.
    pub fn bundle(
        owner: &str,
        database: &str,
        generation: &str,
        stream: &str,
        bundle_index: BundleIndex,
    ) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/g/{}/published/{}/{}",
            Self::database(owner, database)?,
            hex(generation)?,
            hex(stream)?,
            bundle_index.get()
        )))
    }

    /// Immutable encrypted discovery evidence under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn evidence_at(prefix: &str, event_id: &str) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/facts/{}",
            Self::prefix_root(prefix)?,
            hex(event_id)?
        )))
    }

    /// Snapshot pointer under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses a malformed prefix.
    pub fn latest_at(prefix: &str) -> Result<Self, String> {
        Ok(Self(format!("{}/latest", Self::prefix_root(prefix)?)))
    }

    /// Stream registry under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses a malformed prefix.
    pub fn streams_at(prefix: &str) -> Result<Self, String> {
        Ok(Self(format!("{}/streams", Self::prefix_root(prefix)?)))
    }

    /// Grant index under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses a malformed prefix.
    pub fn grants_at(prefix: &str) -> Result<Self, String> {
        Ok(Self(format!("{}/grants", Self::prefix_root(prefix)?)))
    }

    /// Immutable manifest under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn snapshot_manifest_at(prefix: &str, candidate_id: &str) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/snapshot/manifests/{}",
            Self::prefix_root(prefix)?,
            hex(candidate_id)?
        )))
    }

    /// Immutable snapshot file under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn snapshot_file_at(prefix: &str, file_id: &str) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/snapshot/files/{}",
            Self::prefix_root(prefix)?,
            hex(file_id)?
        )))
    }

    /// Immutable writer bundle under a per-snapshot prefix.
    ///
    /// # Errors
    /// Refuses malformed identifiers.
    pub fn bundle_at(
        prefix: &str,
        stream: &str,
        bundle_index: BundleIndex,
    ) -> Result<Self, String> {
        Ok(Self(format!(
            "{}/published/{}/{}",
            Self::prefix_root(prefix)?,
            hex(stream)?,
            bundle_index.get()
        )))
    }

    /// Exact storage path, without a provider endpoint or bucket.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn database(owner: &str, database: &str) -> Result<String, String> {
        Ok(format!("{PREFIX}/o/{}/d/{}", hex(owner)?, hex(database)?))
    }

    fn prefix_root(prefix: &str) -> Result<String, String> {
        Ok(format!("{PREFIX}/p/{}", hex(prefix)?))
    }

    #[cfg(feature = "node")]
    fn bound(&self) -> &[u8] {
        self.0.as_bytes()
    }

    #[cfg(feature = "node")]
    fn signature_input(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = self.bound().to_vec();
        out.push(0);
        out.extend_from_slice(payload);
        out
    }
}

/// Digest and length of sealed inventory bytes announced in a directory fact.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryPointer {
    pub revision: u64,
    pub inventory_sha256: String,
    pub inventory_bytes: u64,
}

impl InventoryPointer {
    /// # Errors
    /// Refuses revision zero, a malformed digest, or an empty inventory object.
    pub fn validate(&self) -> Result<(), String> {
        nonzero(self.revision)?;
        hex(&self.inventory_sha256)?;
        nonzero(self.inventory_bytes)
    }

    /// # Errors
    /// Refuses sealed bytes that disagree with the announced digest and length.
    pub fn verify_bytes(&self, sealed: &[u8]) -> Result<(), String> {
        self.validate()?;
        if sealed.len() as u64 != self.inventory_bytes
            || app_identity_crypto::hex_lower(&Sha256::digest(sealed)) != self.inventory_sha256
        {
            return Err("direct R2 inventory bytes disagree with announcement".into());
        }
        Ok(())
    }
}
