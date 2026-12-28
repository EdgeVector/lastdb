//! Signed requests with which the owner lists and removes stored cloud-log objects.
//!
//! The service cannot read a manifest, so the owner node names what may go. A drop holds only
//! while the snapshot it names is the newest one, and it counts up [`CloudLogListed::drops`]. A
//! snapshot is published against the count that its publisher saw before the upload, so a drop
//! can never take a file from a snapshot that is on its way.

use serde::{Deserialize, Serialize};

use super::{directory::AnnouncementKind, hex, nonzero, WriteTarget};

/// Exact path for a signed POST to list the stored objects of one database.
pub const CLOUD_LOG_LIST_PATH: &str = relay_protocol::relay_path!("cloud-log/list");
/// Exact path for a signed POST to remove stored objects of one database.
pub const CLOUD_LOG_DROP_PATH: &str = relay_protocol::relay_path!("cloud-log/drop");

/// The most objects one drop names. Each takes its own rows in one transaction.
pub const MAX_CLOUD_LOG_DROP: usize = 25;

/// Ask for one page of the stored objects of a database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogList {
    pub owner_locator: String,
    pub database_id: String,
    /// The `next` of the page before this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredObject {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub target: WriteTarget,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudLogListed {
    pub objects: Vec<StoredObject>,
    /// How many drops this database has seen.
    pub drops: u64,
    /// Present when more objects follow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// Remove objects that the newest snapshot replaces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudLogDrop {
    pub owner_locator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub database_id: String,
    /// The newest snapshot, which this drop leaves in place.
    pub revision: u64,
    pub manifest_id: String,
    pub targets: Vec<WriteTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudLogDropped {
    pub dropped: u64,
    pub released_bytes: u64,
}

fn scope(owner: &str, database: &str, signed: &str) -> Result<(), String> {
    hex(owner)?;
    if hex(database)? != signed {
        return Err("cloud log request disagrees with its signed scope".into());
    }
    Ok(())
}

impl CloudLogList {
    /// # Errors
    /// Refuses malformed identifiers and another signed scope.
    pub fn validate(&self, signed_scope: &str) -> Result<(), String> {
        scope(&self.owner_locator, &self.database_id, signed_scope)
    }
}

impl CloudLogDrop {
    /// # Errors
    /// Refuses another scope, an empty or oversized list, and objects that a drop never removes:
    /// the indexes, log files, the named manifest, and evidence other than that of older
    /// snapshots. A reader takes a missing log file for the end of the log.
    pub fn validate(&self, signed_scope: &str) -> Result<(), String> {
        scope(&self.owner_locator, &self.database_id, signed_scope)?;
        if let Some(prefix) = &self.prefix {
            hex(prefix)?;
        }
        nonzero(self.revision)?;
        hex(&self.manifest_id)?;
        if !(1..=MAX_CLOUD_LOG_DROP).contains(&self.targets.len()) {
            return Err("invalid number of cloud log objects to drop".into());
        }
        for (at, target) in self.targets.iter().enumerate() {
            let removable = match target {
                WriteTarget::Manifest { manifest_id, .. } => *manifest_id != self.manifest_id,
                WriteTarget::Evidence {
                    fact: AnnouncementKind::Snapshot { revision, .. },
                    ..
                } => *revision < self.revision,
                WriteTarget::SnapshotFile { .. } => true,
                _ => false,
            };
            if !removable
                || target.database_id() != Some(signed_scope)
                || self.targets[..at].contains(target)
            {
                return Err("a cloud log drop names an object that stays".into());
            }
            target.key_at(&self.owner_locator, self.prefix.as_deref())?;
        }
        Ok(())
    }
}
