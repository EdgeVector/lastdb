//! Signed directory and prefix-rotation contracts for Direct Sync.
//!
//! Every snapshot publishes into a fresh random 64-hex prefix (`r2-sync/v1/p/<prefix>/...`).
//! DynamoDB (served by `frame_relay`) is the single source of truth for a database's active
//! prefix and monotonically increasing epoch.

use serde::{Deserialize, Serialize};

use super::{hex, write::validate_evidence_fact, ObjectKey, WriteTarget, MAX_CLOUD_LOG_DROP};

/// Signed POST to read the active R2 prefix for one database (gated by `Operation::Read`).
pub const CLOUD_LOG_LOCATION_PATH: &str = relay_protocol::relay_path!("cloud-log/location");
/// Signed POST by the owner to flip a database to a staged snapshot prefix (CAS on epoch).
pub const CLOUD_LOG_PREFIX_ACTIVATE_PATH: &str =
    relay_protocol::relay_path!("cloud-log/prefix/activate");
/// Signed POST by the owner to remove objects from a retired prefix.
pub const CLOUD_LOG_PREFIX_DROP_PATH: &str = relay_protocol::relay_path!("cloud-log/prefix/drop");

/// Error field returned when a write targets a prefix that is no longer active.
pub const PREFIX_ROTATED_FIELD: &str = "direct_r2.prefix_rotated";

impl WriteTarget {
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
}

/// Ask `frame_relay` for the current R2 prefix of `database_id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogLocationRequest {
    pub database_id: String,
    /// The node follows a snapshot that is on its way. Otherwise the service answers with the
    /// last complete snapshot and its log until the next one is complete.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub moving: bool,
}

impl CloudLogLocationRequest {
    /// # Errors
    /// Refuses a malformed database ID or scope mismatch.
    pub fn validate(&self, signed_scope: &str) -> Result<(), String> {
        if hex(&self.database_id)? != signed_scope {
            return Err("cloud log location request disagrees with its signed scope".into());
        }
        Ok(())
    }
}

/// Current R2 location of one database, served from DynamoDB after grant admission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogLocation {
    pub database_id: String,
    /// Active per-snapshot prefix (64 lowercase hex). `None` only for legacy unrotated databases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Monotonically increasing epoch of `prefix` (`0` before the first prefixed snapshot).
    pub prefix_epoch: u64,
    /// Legacy owner locator, present only while `prefix` is `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_locator: Option<String>,
    /// The last complete snapshot, while the one of `prefix` is on its way. Its log has ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotPlace>,
}

/// The prefix of a complete snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotPlace {
    /// `None` for a database that had no prefix before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub prefix_epoch: u64,
}

impl CloudLogLocation {
    /// # Errors
    /// Refuses malformed identifiers or inconsistent epoch/prefix pairing.
    pub fn validate(&self) -> Result<(), String> {
        hex(&self.database_id)?;
        match (&self.prefix, self.prefix_epoch) {
            (Some(prefix), epoch) if epoch > 0 => {
                hex(prefix)?;
            }
            (None, 0) => {}
            _ => return Err("inconsistent direct R2 prefix and epoch".into()),
        }
        if let Some(locator) = &self.owner_locator {
            hex(locator)?;
        }
        if let Some(place) = &self.snapshot {
            if place.prefix_epoch.checked_add(1) != Some(self.prefix_epoch)
                || place.prefix.is_some() != (place.prefix_epoch > 0)
                || place.prefix == self.prefix
            {
                return Err("inconsistent place of the last direct R2 snapshot".into());
            }
            place.prefix.as_deref().map(hex).transpose()?;
        }
        Ok(())
    }
}

/// Owner request to atomically switch a database's active prefix.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogPrefixActivate {
    pub owner_locator: String,
    pub database_id: String,
    /// Must match the currently stored `prefix_epoch` (`0` before the first prefixed snapshot).
    pub expected_epoch: u64,
    /// Fresh 64-hex prefix whose `streams` directory is already settled, and whose `latest` is
    /// too unless `open` is set.
    pub prefix: String,
    /// Move the log before its snapshot is there. The old prefix takes no more log files and
    /// stays the last complete snapshot until `latest` is stored on the new one. So every log
    /// file is either on the old prefix, before the snapshot, or on the new one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub open: bool,
    /// One log file of each stream on the old prefix. The service marks the end files of these
    /// streams, so that a reader learns of the move.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ends: Vec<WriteTarget>,
}

impl CloudLogPrefixActivate {
    /// # Errors
    /// Refuses malformed identifiers or scope mismatch.
    pub fn validate(&self, signed_scope: &str) -> Result<(), String> {
        hex(&self.owner_locator)?;
        if hex(&self.database_id)? != signed_scope {
            return Err("cloud log prefix activation disagrees with its signed scope".into());
        }
        hex(&self.prefix)?;
        if self.ends.len() > MAX_CLOUD_LOG_DROP || (!self.open && !self.ends.is_empty()) {
            return Err("invalid number of cloud log streams to mark".into());
        }
        Ok(())
    }
}

/// Result of atomically activating a staged prefix.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogPrefixActivated {
    pub prefix: String,
    pub prefix_epoch: u64,
    /// The previous active prefix that is now retired and eligible for cleanup, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_prefix: Option<String>,
}

/// Owner request to remove objects belonging to a retired prefix (or the legacy unprefixed
/// namespace once a prefix is active).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogPrefixDrop {
    pub owner_locator: String,
    pub database_id: String,
    /// Retired prefix to remove from (`None` = legacy unprefixed namespace).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub targets: Vec<WriteTarget>,
}

impl CloudLogPrefixDrop {
    /// # Errors
    /// Refuses scope mismatches, malformed identifiers, empty/oversized/duplicate target lists,
    /// or targets belonging to another database or owner inventory.
    pub fn validate(&self, signed_scope: &str) -> Result<(), String> {
        hex(&self.owner_locator)?;
        if hex(&self.database_id)? != signed_scope {
            return Err("cloud log prefix drop disagrees with its signed scope".into());
        }
        if let Some(prefix) = &self.prefix {
            hex(prefix)?;
        }
        if !(1..=MAX_CLOUD_LOG_DROP).contains(&self.targets.len()) {
            return Err("invalid number of cloud log objects to drop".into());
        }
        for (at, target) in self.targets.iter().enumerate() {
            if target.database_id() != Some(signed_scope) || self.targets[..at].contains(target) {
                return Err("a retired prefix drop names an invalid or duplicate object".into());
            }
            target.key_at(&self.owner_locator, self.prefix.as_deref())?;
        }
        Ok(())
    }
}
