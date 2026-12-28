//! Signed upload admission for direct R2. No download route or public write credential.
//!
//! Sign the exact JSON body with the existing v5 node request signature. The database
//! header is the target database, or the owner locator for the owner inventory.
//! The client persists its upload ID and exact bytes before the first begin. A pending
//! attempt may only be retried under that same ID, key, checksum, length, and condition.

use serde::{Deserialize, Serialize};

use super::{directory::AnnouncementKind, hex, nonzero, BundleIndex, GrantRegistration, ObjectKey};
use relay_protocol::Upload;

pub use super::write_answer::WriteReceipt;
pub use relay_protocol::CLOUD_LOG_PUT_PATH;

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
    Grants {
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
    /// One file of a writer: direct writes, proposals, or both.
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
            | Self::Grants { database_id }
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
            Self::Inventory | Self::Latest { .. } | Self::Streams { .. } | Self::Grants { .. }
        )
    }

    /// Whether this target is an immutable numbered mutation file.
    #[must_use]
    pub const fn is_bundle_file(&self) -> bool {
        matches!(self, Self::Bundle { .. })
    }

    /// The canonical object key from these checked components, using `prefix` when present
    /// or the legacy `owner`-scoped path when `None`.
    ///
    /// # Errors
    /// Rejects malformed IDs or using a database prefix with owner inventory.
    pub fn key_at(&self, owner: &str, prefix: Option<&str>) -> Result<ObjectKey, String> {
        let Some(prefix) = prefix else {
            return self.key(owner);
        };
        hex(owner)?;
        match self {
            Self::Inventory => Err("owner inventory does not use a database prefix".into()),
            Self::Evidence {
                database_id,
                event_id,
                fact,
            } => {
                hex(database_id)?;
                validate_evidence_fact(fact)?;
                ObjectKey::evidence_at(prefix, event_id)
            }
            Self::Latest { database_id } => {
                hex(database_id)?;
                ObjectKey::latest_at(prefix)
            }
            Self::Streams { database_id } => {
                hex(database_id)?;
                ObjectKey::streams_at(prefix)
            }
            Self::Grants { database_id } => {
                hex(database_id)?;
                ObjectKey::grants_at(prefix)
            }
            Self::Manifest {
                database_id,
                generation,
                manifest_id,
            } => {
                hex(database_id)?;
                hex(generation)?;
                ObjectKey::snapshot_manifest_at(prefix, manifest_id)
            }
            Self::SnapshotFile {
                database_id,
                generation,
                file_id,
            } => {
                hex(database_id)?;
                hex(generation)?;
                ObjectKey::snapshot_file_at(prefix, file_id)
            }
            Self::Bundle {
                database_id,
                generation,
                stream,
                bundle_index,
            } => {
                hex(database_id)?;
                hex(generation)?;
                ObjectKey::bundle_at(prefix, stream, *bundle_index)
            }
        }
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
                validate_evidence_fact(fact)?;
                ObjectKey::evidence(owner, database_id, event_id)
            }
            Self::Latest { database_id } => ObjectKey::latest(owner, database_id),
            Self::Streams { database_id } => ObjectKey::streams(owner, database_id),
            Self::Grants { database_id } => ObjectKey::grants(owner, database_id),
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

fn validate_evidence_fact(fact: &AnnouncementKind) -> Result<(), String> {
    match fact {
        AnnouncementKind::Register { stream_tag, .. } => {
            hex(stream_tag)?;
            Ok(())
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
            Ok(())
        }
        AnnouncementKind::Inventory { .. } => {
            Err("inventory uses the owner inventory object, not evidence".into())
        }
        AnnouncementKind::Grant {
            grant_id,
            grantee,
            role,
            until_ms,
        } => GrantRegistration {
            grant_id: grant_id.clone(),
            grantee: grantee.clone(),
            role: *role,
            until_ms: *until_ms,
        }
        .validate(),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub target: WriteTarget,
    pub upload_id: String,
    pub bytes: u64,
    pub blob_id: String,
    /// Owner-signed grant the relay indexes without decrypting the uploaded object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_registration: Option<GrantRegistration>,
    /// With the evidence of a snapshot: the count of drops ([`super::CloudLogListed::drops`])
    /// before its files went up. The service refuses the snapshot when another drop came since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drops: Option<u64>,
}

impl CloudLogPut {
    /// # Errors
    /// Refuses malformed targets, identifiers, sizes, and signed scopes.
    pub fn validate(&self, signed_scope: &str) -> Result<ObjectKey, String> {
        if self.target.is_mutable() {
            return Err("cloud log uploads cannot replace server-owned indexes".into());
        }
        if let Some(grant) = &self.grant_registration {
            grant.validate()?;
        }
        WriteBegin {
            owner_locator: self.owner_locator.clone(),
            prefix: self.prefix.clone(),
            target: self.target.clone(),
            upload_id: self.upload_id.clone(),
            bytes: self.bytes,
            blob_id: self.blob_id.clone(),
            condition: WriteCondition::CreateOnly,
            grant_registration: self.grant_registration.clone(),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub target: WriteTarget,
    pub upload_id: String,
    pub bytes: u64,
    /// Lowercase SHA-256 over the exact ciphertext to upload.
    pub blob_id: String,
    pub condition: WriteCondition,
    /// Owner-signed grant the relay indexes without decrypting the uploaded object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_registration: Option<GrantRegistration>,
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
        if let Some(grant) = &self.grant_registration {
            grant.validate()?;
        }
        if let WriteTarget::Evidence { event_id, .. } = &self.target {
            if event_id != &self.blob_id || !(1..=32768).contains(&self.bytes) {
                return Err("invalid direct R2 evidence bytes".into());
            }
        }
        validate_write_scope(
            &self.owner_locator,
            self.prefix.as_deref(),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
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
            self.prefix.as_deref(),
            &self.target,
            &self.upload_id,
            signed_scope,
        )
    }
}

fn validate_write_scope(
    owner_locator: &str,
    prefix: Option<&str>,
    target: &WriteTarget,
    upload_id: &str,
    signed_scope: &str,
) -> Result<ObjectKey, String> {
    hex(upload_id)?;
    if let Some(prefix) = prefix {
        hex(prefix)?;
    }
    if signed_scope != target.database_id().unwrap_or(owner_locator) {
        return Err("direct R2 target disagrees with signed request scope".into());
    }
    target.key_at(owner_locator, prefix)
}
