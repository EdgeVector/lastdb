//! Signed intent in, server-owned discovery index out. The owner signs and seals
//! one fact at a time. Only the service serializes the resulting collection.
use super::{hex, GrantRegistration, InventoryPointer, ObjectKey, WriteTarget};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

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
    /// Replaceable owner inventory. Sealed bytes hold every owned database.
    Inventory {
        revision: u64,
        inventory_sha256: String,
        inventory_bytes: u64,
    },
    /// Owner-signed grant the relay indexes without opening sealed bundles.
    Grant {
        grant_id: String,
        grantee: String,
        role: super::GrantRole,
        until_ms: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Announcement {
    pub owner_locator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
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
            AnnouncementKind::Register { stream_tag, .. } => {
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
                if *revision == 0 || !(1..=relay_protocol::MANIFEST_LIMIT).contains(manifest_bytes)
                {
                    return Err("invalid snapshot announcement".into());
                }
            }
            AnnouncementKind::Inventory {
                revision,
                inventory_sha256,
                inventory_bytes,
            } => InventoryPointer {
                revision: *revision,
                inventory_sha256: inventory_sha256.clone(),
                inventory_bytes: *inventory_bytes,
            }
            .validate()?,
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
            .validate()?,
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
        let mut grants = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for row in &self.entries {
            row.validate()?;
            if !ids.insert(&row.event_id) {
                return Err("duplicate discovery event".into());
            }
            match &row.kind {
                AnnouncementKind::Register { stream_tag, .. }
                    if self.revision == self.entries.len() as u64 && tags.insert(stream_tag) => {}
                AnnouncementKind::Snapshot { revision, .. }
                    if self.entries.len() == 1 && *revision == self.revision => {}
                AnnouncementKind::Inventory { revision, .. }
                    if self.entries.len() == 1 && *revision == self.revision => {}
                AnnouncementKind::Grant { grant_id, .. }
                    if self.revision == self.entries.len() as u64 && grants.insert(grant_id) => {}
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
        match &self.kind {
            AnnouncementKind::Register { .. } => WriteTarget::Streams { database_id },
            AnnouncementKind::Snapshot { .. } => WriteTarget::Latest { database_id },
            AnnouncementKind::Inventory { .. } => WriteTarget::Inventory,
            AnnouncementKind::Grant { .. } => WriteTarget::Grants { database_id },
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
        let expected = match &self.kind {
            AnnouncementKind::Inventory { .. } => self.owner_locator.as_str(),
            _ => self.database_id.as_str(),
        };
        if hex(expected)? != signed_scope {
            return Err("wrong announcement scope".into());
        }
        if let Some(prefix) = &self.prefix {
            hex(prefix)?;
        }
        self.fact().validate()?;
        self.target()
            .key_at(hex(&self.owner_locator)?, self.prefix.as_deref())
    }

    /// Compute the next service revision. Exact replays are no-ops.
    /// A conflict must never authorize an unconditional replacement.
    ///
    /// # Errors
    /// Rejects duplicate stream or grant registrations with different evidence,
    /// gaps, rollbacks, generation changes and inventory revision mismatches.
    pub fn advance(&self, current: Option<&Directory>) -> Result<Option<Directory>, String> {
        let scope = match &self.kind {
            AnnouncementKind::Inventory { .. } => self.owner_locator.as_str(),
            _ => self.database_id.as_str(),
        };
        self.validate(scope)?;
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
                        AnnouncementKind::Register { stream_tag, .. } => stream_tag.clone(),
                        _ => String::new(),
                    });
                }
                (AnnouncementKind::Grant { .. }, AnnouncementKind::Grant { .. }) => {
                    next.entries.extend_from_slice(&old.entries);
                    next.entries.sort_by_key(|item| match &item.kind {
                        AnnouncementKind::Grant { grant_id, .. } => grant_id.clone(),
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
                (
                    AnnouncementKind::Inventory { .. },
                    AnnouncementKind::Inventory { revision, .. },
                ) if *revision == next.revision => {}
                _ => return Err("conflicting discovery event".into()),
            }
        }
        next.validate()?;
        Ok(Some(next))
    }
}
