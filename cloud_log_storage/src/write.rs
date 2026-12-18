//! Signed upload admission for direct R2. No download route or public write credential.
//!
//! Sign the exact JSON body with the existing v5 node request signature. The database
//! header is the target database, or the owner locator for the owner inventory.
//! The client persists its upload ID and exact bytes before the first begin. A pending
//! attempt may only be retried under that same ID, key, checksum, length, and condition.

use serde::{Deserialize, Serialize};

use super::{directory::AnnouncementKind, hex, nonzero, BundleIndex, ObjectKey};
use relay_protocol::Upload;

/// The sole registered-owner cloud-log upload endpoint.
pub const CLOUD_LOG_PUT_PATH: &str = relay_protocol::relay_path!("log/put");

/// Exact path for a signed POST to obtain or resume an upload lease.
pub const WRITE_BEGIN_PATH: &str = relay_protocol::relay_path!("direct-r2/begin");
/// Exact path for a signed POST to reconcile a lease against the authoritative store.
pub const WRITE_COMMIT_PATH: &str = relay_protocol::relay_path!("direct-r2/commit");

/// The object role and its typed key components, not a caller-supplied bucket or URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WriteTarget {
    Inventory,
    Evidence {
        database_id: String,
        event_id: String,
        fact: AnnouncementKind,
    },
    Latest {
        database_id: String,
    },
    Streams {
        database_id: String,
    },
    Manifest {
        database_id: String,
        generation: String,
        manifest_id: String,
    },
    SnapshotFile {
        database_id: String,
        generation: String,
        file_id: String,
    },
    Bundle {
        database_id: String,
        generation: String,
        stream: String,
        bundle_index: BundleIndex,
    },
}

impl WriteTarget {
    /// Database scope used to authenticate a database write; none for owner inventory.
    #[must_use]
    pub fn database_id(&self) -> Option<&str> {
        match self {
            Self::Inventory => None,
            Self::Evidence { database_id, .. }
            | Self::Latest { database_id }
            | Self::Streams { database_id }
            | Self::Manifest { database_id, .. }
            | Self::SnapshotFile { database_id, .. }
            | Self::Bundle { database_id, .. } => Some(database_id),
        }
    }

    /// Whether this object may be advanced using conditional replacement.
    #[must_use]
    pub const fn is_mutable(&self) -> bool {
        matches!(
            self,
            Self::Inventory | Self::Latest { .. } | Self::Streams { .. }
        )
    }

    /// The canonical object key from these checked components.
    ///
    /// # Errors
    /// Rejects malformed IDs.
    pub fn key(&self, owner: &str) -> Result<ObjectKey, String> {
        match self {
            Self::Inventory => ObjectKey::owner_inventory(owner),
            Self::Evidence {
                database_id,
                event_id,
                fact,
            } => {
                match fact {
                    AnnouncementKind::Register { stream_tag } => {
                        hex(stream_tag)?;
                    }
                    AnnouncementKind::Snapshot {
                        generation,
                        manifest_id,
                        manifest_sha256,
                        manifest_bytes,
                        revision,
                    } => {
                        hex(generation)?;
                        hex(manifest_id)?;
                        hex(manifest_sha256)?;
                        nonzero(*revision)?;
                        if !(1..=relay_protocol::MANIFEST_LIMIT).contains(manifest_bytes) {
                            return Err("invalid direct R2 snapshot evidence".into());
                        }
                    }
                    AnnouncementKind::Inventory => return Err("invalid direct R2 evidence".into()),
                }
                ObjectKey::evidence(owner, database_id, event_id)
            }
            Self::Latest { database_id } => ObjectKey::latest(owner, database_id),
            Self::Streams { database_id } => ObjectKey::streams(owner, database_id),
            Self::Manifest {
                database_id,
                generation,
                manifest_id,
            } => ObjectKey::snapshot_manifest(owner, database_id, generation, manifest_id),
            Self::SnapshotFile {
                database_id,
                generation,
                file_id,
            } => ObjectKey::snapshot_file(owner, database_id, generation, file_id),
            Self::Bundle {
                database_id,
                generation,
                stream,
                bundle_index,
            } => ObjectKey::bundle(owner, database_id, generation, stream, *bundle_index),
        }
    }
}

/// A signed write uses exactly one condition. No unconditional PUT is allowed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WriteCondition {
    CreateOnly,
    MatchEtag { etag: String },
}

impl WriteCondition {
    /// Validate the condition for the target role.
    ///
    /// # Errors
    /// Rejects replacing immutable objects and weak, wildcard, or malformed ETags.
    pub fn validate(&self, target: &WriteTarget) -> Result<(), String> {
        match self {
            Self::CreateOnly => Ok(()),
            Self::MatchEtag { etag } if target.is_mutable() && valid_strong_etag(etag) => Ok(()),
            Self::MatchEtag { .. } => Err("invalid direct R2 replacement condition".into()),
        }
    }
}

fn valid_strong_etag(etag: &str) -> bool {
    etag.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .is_some_and(|s| {
            (1..=128).contains(&s.len())
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
}

/// Request a server-selected upload URL for exact encrypted cloud-log bytes.
/// The existing signed database scope authenticates this request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogPut {
    pub owner_locator: String,
    pub target: WriteTarget,
    pub upload_id: String,
    pub bytes: u64,
    pub blob_id: String,
}

impl CloudLogPut {
    /// # Errors
    /// Refuses malformed targets, identifiers, sizes, and signed scopes.
    pub fn validate(&self, signed_scope: &str) -> Result<ObjectKey, String> {
        if self.target.is_mutable() {
            return Err("cloud log uploads cannot replace server-owned indexes".into());
        }
        WriteBegin {
            owner_locator: self.owner_locator.clone(),
            target: self.target.clone(),
            upload_id: self.upload_id.clone(),
            bytes: self.bytes,
            blob_id: self.blob_id.clone(),
            condition: WriteCondition::CreateOnly,
        }
        .validate(signed_scope)
    }
}

/// Result of requesting a cloud-log upload URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CloudLogAnswer {
    Upload { upload: Upload },
    Committed { receipt: WriteReceipt },
    BundleConflict,
}

/// Signed request for an exact conditional PUT, scoped to a paid storage owner.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteBegin {
    pub owner_locator: String,
    pub target: WriteTarget,
    pub upload_id: String,
    pub bytes: u64,
    /// Lowercase SHA-256 over the exact ciphertext to upload.
    pub blob_id: String,
    pub condition: WriteCondition,
}

impl WriteBegin {
    /// Validate the lease request and return the canonical object key.
    ///
    /// # Errors
    /// Rejects invalid lengths, digest, identifiers, condition or signed scope.
    pub fn validate(&self, signed_scope: &str) -> Result<ObjectKey, String> {
        nonzero(self.bytes)?;
        hex(&self.blob_id)?;
        self.condition.validate(&self.target)?;
        if let WriteTarget::Evidence { event_id, .. } = &self.target {
            if event_id != &self.blob_id || !(1..=32768).contains(&self.bytes) {
                return Err("invalid direct R2 evidence bytes".into());
            }
        }
        validate_write_scope(
            &self.owner_locator,
            &self.target,
            &self.upload_id,
            signed_scope,
        )
    }
}

/// Signed request to reconcile a specific persisted lease, never a caller-provided ETag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteCommit {
    pub owner_locator: String,
    pub target: WriteTarget,
    pub upload_id: String,
}

impl WriteCommit {
    /// Validate the signed scope and return the canonical key for this exact lease.
    ///
    /// # Errors
    /// Rejects invalid identifiers or signed scope.
    pub fn validate(&self, signed_scope: &str) -> Result<ObjectKey, String> {
        validate_write_scope(
            &self.owner_locator,
            &self.target,
            &self.upload_id,
            signed_scope,
        )
    }
}

fn validate_write_scope(
    owner_locator: &str,
    target: &WriteTarget,
    upload_id: &str,
    signed_scope: &str,
) -> Result<ObjectKey, String> {
    hex(upload_id)?;
    if signed_scope != target.database_id().unwrap_or(owner_locator) {
        return Err("direct R2 target disagrees with signed request scope".into());
    }
    target.key(owner_locator)
}

/// Authority checked the stored object's exact digest and length before issuing this receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReceipt {
    pub bytes: u64,
    pub blob_id: String,
    pub etag: String,
}

/// Authorize a PUT, replay a confirmed receipt, or stop a divergent stream writer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WriteBeginAnswer {
    Upload {
        upload: Upload,
    },
    Committed {
        receipt: WriteReceipt,
    },
    /// A different ciphertext has already been confirmed at this exact bundle key.
    /// An unsettled lease or a stale metadata ETag is not a clone conflict.
    BundleConflict,
}

impl WriteBegin {
    /// Compare an authenticated request with a settled lease in the same account.
    /// Only immutable bundle receipts are reusable across upload IDs. A pending
    /// reservation cannot establish that a competing writer has published.
    #[must_use]
    pub fn settled_bundle(&self, prior: &Self, receipt: &WriteReceipt) -> Option<WriteBeginAnswer> {
        if !matches!(&self.target, WriteTarget::Bundle { .. })
            || self.target != prior.target
            || self.owner_locator != prior.owner_locator
            || self.condition != WriteCondition::CreateOnly
            || prior.condition != WriteCondition::CreateOnly
            || receipt.blob_id != prior.blob_id
            || receipt.bytes != prior.bytes
            || receipt.etag.is_empty()
        {
            return None;
        }
        if receipt.blob_id == self.blob_id && receipt.bytes == self.bytes {
            Some(WriteBeginAnswer::Committed {
                receipt: receipt.clone(),
            })
        } else {
            Some(WriteBeginAnswer::BundleConflict)
        }
    }
}

/// The result of checking a lease against the authoritative object store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WriteCommitAnswer {
    /// Authoritative absence, or the prior matching ETag is still visible. Retry exact bytes.
    Pending,
    Committed {
        receipt: WriteReceipt,
    },
    /// Another object occupies the key. Do not advance the file cursor.
    Conflict,
}
