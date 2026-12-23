//! Storage contract for direct R2 sync v1. No network, clock, randomness, or provider API.
//! It does not extend or change any relay route. Consumers still verify signed log
//! frames, the applied chain, and capture the store only at completed bundle boundaries.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod bundle;
#[cfg(feature = "node")]
mod crypto;
pub mod directory;
mod write;
pub use bundle::{decode_bundle, BundleCursor, BundleIndex, DecodedBundle, FIRST_BUNDLE_INDEX};
#[cfg(feature = "node")]
pub use crypto::{
    open_object, owner_locator, seal_object, sign_metadata, snapshot_file_id, verify_metadata,
};

pub use write::{
    CloudLogAnswer, CloudLogPut, WriteBegin, WriteCondition, WriteReceipt, WriteTarget,
    CLOUD_LOG_PUT_PATH,
};

/// Routes retained only for the isolated singleton proof configuration.
pub mod legacy_proof {
    pub use crate::write::{
        WriteBeginAnswer, WriteCommit, WriteCommitAnswer, WRITE_BEGIN_PATH, WRITE_COMMIT_PATH,
    };
}

use relay_protocol::{is_hex64, validate_entries_structure, SnapshotFileEntry};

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

    /// Immutable published bundle at its consecutive file index, not its first mutation sequence.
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

    /// Exact storage path, without a provider endpoint or bucket.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn database(owner: &str, database: &str) -> Result<String, String> {
        Ok(format!("{PREFIX}/o/{}/d/{}", hex(owner)?, hex(database)?))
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

/// An owned database discovered through the node-key-derived inventory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedDatabase {
    pub database_id: String,
    pub creation_id: String,
}

/// Signed and encrypted recovery entry point. Contains owned databases, not joined shares.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerInventory {
    pub revision: u64,
    pub databases: Vec<OwnedDatabase>,
}

impl OwnerInventory {
    /// # Errors
    /// Refuses revision zero, malformed identifiers, and duplicate database IDs.
    pub fn validate(&self) -> Result<(), String> {
        nonzero(self.revision)?;
        let mut seen = BTreeSet::new();
        for database in &self.databases {
            if !seen.insert(hex(&database.database_id)?) {
                return Err("direct R2 inventory repeats a database".into());
            }
            hex(&database.creation_id)?;
        }
        Ok(())
    }
}

/// Database and snapshot manifest pinned by the mutable `latest` object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatestSnapshot {
    pub creation_id: String,
    pub generation: String,
    pub revision: u64,
    pub manifest_id: String,
    pub manifest_sha256: String,
    pub manifest_bytes: u64,
}

impl LatestSnapshot {
    /// # Errors
    /// Refuses malformed identifiers, revision zero, and an empty manifest.
    pub fn validate(&self) -> Result<(), String> {
        hex(&self.creation_id)?;
        hex(&self.generation)?;
        hex(&self.manifest_id)?;
        hex(&self.manifest_sha256)?;
        nonzero(self.revision)?;
        nonzero(self.manifest_bytes)
    }

    /// # Errors
    /// Refuses stored manifest bytes that do not match the signed pointer.
    pub fn verify_manifest_bytes(&self, sealed: &[u8]) -> Result<(), String> {
        self.validate()?;
        if sealed.len() as u64 != self.manifest_bytes
            || app_identity_crypto::hex_lower(&Sha256::digest(sealed)) != self.manifest_sha256
        {
            return Err("direct R2 manifest bytes disagree with latest".into());
        }
        Ok(())
    }

    /// Check the authenticated, decoded manifest after checking its stored bytes and signature.
    ///
    /// # Errors
    /// Refuses a manifest for a different creation, generation or snapshot revision.
    pub fn verify_manifest_identity(
        &self,
        manifest: &DirectSnapshotManifest,
    ) -> Result<(), String> {
        self.validate()?;
        manifest.validate()?;
        if self.creation_id != manifest.creation_id
            || self.generation != manifest.generation
            || self.revision != manifest.revision
        {
            return Err("direct R2 manifest identity disagrees with latest".into());
        }
        Ok(())
    }
}

/// A writer binding. A clone keeps this exact stream, never a synthesized replacement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredStream {
    pub stream: String,
    pub signer: String,
    /// First signed mutation in this generation, carried separately from file numbering.
    pub first_mutation_seq: u64,
}

/// The owner-signed writer roster for a generation. There are no live heads in it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRegistry {
    pub creation_id: String,
    pub generation: String,
    pub revision: u64,
    pub streams: Vec<RegisteredStream>,
}

impl StreamRegistry {
    /// # Errors
    /// Refuses malformed fields or stream IDs repeated in the same generation.
    pub fn validate(&self) -> Result<(), String> {
        hex(&self.creation_id)?;
        hex(&self.generation)?;
        nonzero(self.revision)?;
        let mut seen = BTreeSet::new();
        for stream in &self.streams {
            if !seen.insert(hex(&stream.stream)?) {
                return Err("direct R2 roster repeats a stream".into());
            }
            hex(&stream.signer)?;
            nonzero(stream.first_mutation_seq)?;
        }
        Ok(())
    }
}

/// Resume cursor at a completed file boundary. File index locates the object;
/// mutation sequence and last entry ID verify the chain inside it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotCursor {
    pub stream: String,
    pub next_bundle_index: BundleIndex,
    pub next_mutation_seq: u64,
    pub last_entry_id: Option<String>,
}

/// A snapshot manifest independently versioned by the direct R2 object namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectSnapshotManifest {
    pub creation_id: String,
    pub generation: String,
    pub revision: u64,
    pub roster_revision: u64,
    /// SHA-256 and lengths describe verified plaintext; object keys use opaque file IDs.
    pub files: Vec<SnapshotFileEntry>,
    pub cursors: Vec<SnapshotCursor>,
}

impl SnapshotCursor {
    /// Take a checkpoint cursor after an entire verified bundle has been applied.
    #[must_use]
    pub fn after_applied_bundle(bundle: &DecodedBundle) -> Self {
        let next = bundle.next();
        Self {
            stream: next.stream.to_hex(),
            next_bundle_index: next.next_bundle_index,
            next_mutation_seq: next.next_mutation_seq,
            last_entry_id: Some(next.previous.to_hex()),
        }
    }
}

impl DirectSnapshotManifest {
    /// # Errors
    /// Refuses malformed fields, invalid file entries, and repeated cursors.
    pub fn validate(&self) -> Result<(), String> {
        hex(&self.creation_id)?;
        hex(&self.generation)?;
        nonzero(self.revision)?;
        nonzero(self.roster_revision)?;
        validate_entries_structure(&self.files)?;
        let mut seen = BTreeSet::new();
        for cursor in &self.cursors {
            if !seen.insert(hex(&cursor.stream)?) {
                return Err("direct R2 snapshot repeats a stream cursor".into());
            }
            nonzero(cursor.next_mutation_seq)?;
            if let Some(id) = &cursor.last_entry_id {
                hex(id)?;
            }
        }
        Ok(())
    }

    /// Validate the cursor set against the roster at capture, not a newer mutable roster.
    /// The caller takes each advanced cursor only after applying a whole bundle, not mid-file.
    ///
    /// # Errors
    /// Refuses a different roster, missing cursors, and cursors inconsistent with the first key.
    pub fn validate_capture(&self, roster: &StreamRegistry) -> Result<(), String> {
        self.validate()?;
        roster.validate()?;
        if self.creation_id != roster.creation_id
            || self.generation != roster.generation
            || self.roster_revision != roster.revision
            || self.cursors.len() != roster.streams.len()
        {
            return Err("direct R2 snapshot and captured roster disagree".into());
        }
        let by_stream: BTreeMap<_, _> = self
            .cursors
            .iter()
            .map(|cursor| (cursor.stream.as_str(), cursor))
            .collect();
        for stream in &roster.streams {
            let cursor = by_stream
                .get(stream.stream.as_str())
                .ok_or("direct R2 snapshot is missing a roster cursor")?;
            let files = cursor.next_bundle_index.get() - FIRST_BUNDLE_INDEX.get();
            let valid = cursor
                .next_mutation_seq
                .checked_sub(stream.first_mutation_seq)
                .is_some_and(|mutations| {
                    (if files == 0 {
                        mutations == 0
                    } else {
                        mutations >= files
                    }) && cursor.last_entry_id.is_some()
                        == (cursor.next_mutation_seq > stream.first_mutation_seq)
                });
            if !valid {
                return Err("direct R2 snapshot cursor disagrees with stream start".into());
            }
        }
        Ok(())
    }
}
