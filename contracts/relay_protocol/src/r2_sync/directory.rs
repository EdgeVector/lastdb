//! Signed intent in, server-owned discovery index out. The owner signs and seals
//! one fact at a time. Only the service serializes the resulting collection.
use super::{hex, ObjectKey, WriteTarget};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const ANNOUNCE_PATH: &str = crate::relay_path!("direct-r2/announce");
pub const DIRECTORY_LIMIT: usize = 256 * 1024;
const RESOURCE: &str = "lastdb-r2-directory-v1";
const MAX_FACT: usize = 32 * 1024;

/// Stable, opaque idempotency key for one device stream.
///
/// # Errors
/// Refuses malformed stream identifiers.
pub fn stream_tag(stream: &str) -> Result<String, String> {
    Ok(format!("{:x}", Sha256::digest(hex(stream)?.as_bytes())))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AnnouncementKind {
    Register {
        stream_tag: String,
    },
    Snapshot {
        generation: String,
        manifest_id: String,
        manifest_sha256: String,
        manifest_bytes: u64,
        revision: u64,
    },
    Inventory,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Announcement {
    pub owner_locator: String,
    pub database_id: String,
    pub event_id: String,
    pub kind: AnnouncementKind,
    pub sealed: String,
}

/// No namespace, identity or database identifier is copied into a public index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fact {
    pub kind: AnnouncementKind,
    pub event_id: String,
    pub sealed: String,
}

fn evidence(value: &str, id: &str) -> Result<Vec<u8>, String> {
    if value.len() > MAX_FACT * 2 {
        return Err("oversized discovery fact".into());
    }
    let bytes = STANDARD
        .decode(value)
        .map_err(|_| "invalid discovery fact")?;
    if !(1..=MAX_FACT).contains(&bytes.len()) || format!("{:x}", Sha256::digest(&bytes)) != id {
        return Err("discovery fact digest mismatch".into());
    }
    Ok(bytes)
}

impl Fact {
    /// Decode a single signed, encrypted statement. Readers must still authenticate it.
    ///
    /// # Errors
    /// Refuses missing, oversized or corrupted evidence.
    pub fn evidence(&self) -> Result<Vec<u8>, String> {
        evidence(&self.sealed, &self.event_id)
    }

    fn validate(&self) -> Result<(), String> {
        self.evidence()?;
        match &self.kind {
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
                if *revision == 0 || !(1..=crate::MANIFEST_LIMIT).contains(manifest_bytes) {
                    return Err("invalid snapshot announcement".into());
                }
            }
            AnnouncementKind::Inventory => {}
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Directory {
    format: String,
    pub revision: u64,
    pub entries: Vec<Fact>,
}

impl Directory {
    fn validate(&self) -> Result<(), String> {
        if self.format != RESOURCE || self.entries.is_empty() || self.entries.len() > 256 {
            return Err("invalid discovery index".into());
        }
        let mut tags = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for row in &self.entries {
            row.validate()?;
            if !ids.insert(&row.event_id) {
                return Err("duplicate discovery event".into());
            }
            match &row.kind {
                AnnouncementKind::Register { stream_tag }
                    if self.revision == self.entries.len() as u64 && tags.insert(stream_tag) => {}
                AnnouncementKind::Snapshot { revision, .. }
                    if self.entries.len() == 1 && *revision == self.revision => {}
                AnnouncementKind::Inventory if self.entries.len() == 1 && self.revision == 1 => {}
                _ => return Err("inconsistent discovery index".into()),
            }
        }
        Ok(())
    }

    /// Decode a bounded server response. Owner signatures are checked separately.
    ///
    /// # Errors
    /// Refuses malformed, ambiguous and inconsistent entries.
    pub fn parse(raw: &[u8]) -> Result<Self, String> {
        if raw.len() > DIRECTORY_LIMIT {
            return Err("oversized discovery index".into());
        }
        let value: Self = serde_json::from_slice(raw).map_err(|_| "invalid discovery index")?;
        value.validate()?;
        Ok(value)
    }

    /// Encode the exact object for a conditional service write.
    ///
    /// # Errors
    /// Rejects a malformed or oversized index.
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| "cannot encode discovery index")?;
        if bytes.len() > DIRECTORY_LIMIT {
            return Err("oversized discovery index".into());
        }
        Ok(bytes)
    }
}

impl Announcement {
    /// # Errors
    /// Refuses malformed or mismatched ciphertext.
    pub fn evidence(&self) -> Result<Vec<u8>, String> {
        evidence(&self.sealed, &self.event_id)
    }

    #[must_use]
    pub fn target(&self) -> WriteTarget {
        let database_id = self.database_id.clone();
        match self.kind {
            AnnouncementKind::Register { .. } => WriteTarget::Streams { database_id },
            AnnouncementKind::Snapshot { .. } => WriteTarget::Latest { database_id },
            AnnouncementKind::Inventory => WriteTarget::Inventory,
        }
    }

    fn fact(&self) -> Fact {
        Fact {
            kind: self.kind.clone(),
            event_id: self.event_id.clone(),
            sealed: self.sealed.clone(),
        }
    }

    /// Check an authenticated event against its signed database header.
    ///
    /// # Errors
    /// Refuses a foreign scope, invalid identifier or malformed event.
    pub fn validate(&self, signed_scope: &str) -> Result<ObjectKey, String> {
        if hex(&self.database_id)? != signed_scope {
            return Err("wrong announcement scope".into());
        }
        self.fact().validate()?;
        self.target().key(hex(&self.owner_locator)?)
    }

    /// Compute the next service revision. Exact replays are no-ops.
    /// A conflict must never authorize an unconditional replacement.
    ///
    /// # Errors
    /// Rejects duplicate stream registrations with different evidence,
    /// gaps, rollbacks, generation changes and unknown inventory replacements.
    pub fn advance(&self, current: Option<&Directory>) -> Result<Option<Directory>, String> {
        self.validate(&self.database_id)?;
        let row = self.fact();
        let mut next = Directory {
            format: RESOURCE.into(),
            revision: 1,
            entries: vec![row.clone()],
        };
        if let Some(old) = current {
            old.validate()?;
            if old.entries.contains(&row) {
                return Ok(None);
            }
            next.revision = old
                .revision
                .checked_add(1)
                .ok_or("discovery revision exhausted")?;
            match (&old.entries[0].kind, &row.kind) {
                (AnnouncementKind::Register { .. }, AnnouncementKind::Register { .. }) => {
                    next.entries.extend_from_slice(&old.entries);
                    next.entries.sort_by_key(|item| match &item.kind {
                        AnnouncementKind::Register { stream_tag } => stream_tag.clone(),
                        _ => String::new(),
                    });
                }
                (
                    AnnouncementKind::Snapshot { generation: a, .. },
                    AnnouncementKind::Snapshot {
                        generation: b,
                        revision,
                        ..
                    },
                ) if a == b && *revision == next.revision => {}
                _ => return Err("conflicting discovery event".into()),
            }
        }
        next.validate()?;
        Ok(Some(next))
    }
}
