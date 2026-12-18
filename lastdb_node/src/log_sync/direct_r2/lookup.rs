//! The directory orders publications. Only path-bound owner signatures establish
//! the inventory, snapshot pointer and writer identities in those publications.

use app_identity_crypto::VerifyingKey;
use relay_protocol::r2_sync::directory::{stream_tag, AnnouncementKind, Directory};
use relay_protocol::r2_sync::{
    open_object, owner_locator, verify_metadata, LatestSnapshot, ObjectKey, OwnedDatabase,
    OwnerInventory, StreamRegistry,
};
use serde::de::DeserializeOwned;

use super::facts::{SnapshotProof, WriterProof};

// Legacy proof objects have the binary Unified wrapper. Never retry a
// malformed directory as an owner payload or accept a nested directory.
pub(in crate::log_sync) fn is_directory(bytes: &[u8]) -> bool {
    bytes.first() == Some(&b'{')
}

fn signed<T: DeserializeOwned>(
    bytes: &[u8],
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<T, String> {
    let opened =
        open_object(path, key, bytes).map_err(|_| "cannot open direct R2 owner evidence")?;
    verify_metadata(path, owner, &opened)
        .map_err(|_| "invalid direct R2 owner signature or metadata".into())
}

pub(in crate::log_sync) fn inventory(
    bytes: &[u8],
    path: &ObjectKey,
    seed: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<OwnerInventory, String> {
    if !is_directory(bytes) {
        let value: OwnerInventory = signed(bytes, path, seed, owner)?;
        value.validate()?;
        return Ok(value);
    }
    let directory = Directory::parse(bytes)?;
    let [fact] = directory.entries.as_slice() else {
        return Err("direct R2 inventory requires one publication".into());
    };
    if directory.revision != 1 || !matches!(fact.kind, AnnouncementKind::Inventory) {
        return Err("invalid direct R2 inventory publication".into());
    }
    // The service copies the original snapshot evidence into inventory.
    // Its signature and ciphertext remain bound to the database's latest path.
    let locator = owner_locator(seed);
    if ObjectKey::owner_inventory(&locator)? != *path {
        return Err("direct R2 inventory belongs to another owner".into());
    }
    let database_id = crate::personal_identity::database_id(seed);
    let key = crate::host::owned::content_encryption_key(seed, &database_id)?;
    let latest_path = ObjectKey::latest(&locator, &database_id)?;
    let snapshot = snapshot(&fact.evidence()?, &latest_path, &key, owner)?;
    if snapshot.revision != 1 {
        return Err("direct R2 inventory requires the first snapshot".into());
    }
    let value = OwnerInventory {
        revision: directory.revision,
        databases: vec![OwnedDatabase {
            database_id,
            creation_id: snapshot.creation_id,
        }],
    };
    value.validate()?;
    Ok(value)
}

fn snapshot(
    bytes: &[u8],
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<LatestSnapshot, String> {
    let proof: SnapshotProof = signed(bytes, path, key, owner)?;
    proof.validate(path)?;
    Ok(proof.latest)
}

pub(in crate::log_sync) fn latest(
    bytes: &[u8],
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<LatestSnapshot, String> {
    if !is_directory(bytes) {
        let value: LatestSnapshot = signed(bytes, path, key, owner)?;
        value.validate()?;
        return Ok(value);
    }
    let directory = Directory::parse(bytes)?;
    let [fact] = directory.entries.as_slice() else {
        return Err("direct R2 snapshot requires one publication".into());
    };
    let AnnouncementKind::Snapshot {
        generation,
        manifest_id,
        manifest_sha256,
        manifest_bytes,
        revision,
    } = &fact.kind
    else {
        return Err("unexpected direct R2 snapshot publication".into());
    };
    let value = snapshot(&fact.evidence()?, path, key, owner)?;
    if &value.generation != generation
        || &value.manifest_id != manifest_id
        || &value.manifest_sha256 != manifest_sha256
        || value.manifest_bytes != *manifest_bytes
        || value.revision != *revision
        || value.revision != directory.revision
    {
        return Err("direct R2 directory differs from its signed snapshot".into());
    }
    Ok(value)
}

pub(super) fn registration(
    bytes: &[u8],
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<WriterProof, String> {
    let proof: WriterProof = signed(bytes, path, key, owner)?;
    proof.validate(owner)?;
    Ok(proof)
}

pub(in crate::log_sync) fn roster(
    bytes: &[u8],
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<StreamRegistry, String> {
    if !is_directory(bytes) {
        let value: StreamRegistry = signed(bytes, path, key, owner)?;
        value.validate()?;
        return Ok(value);
    }
    let directory = Directory::parse(bytes)?;
    if directory.entries.len() as u64 != directory.revision {
        return Err("direct R2 directory revision disagrees with its registration count".into());
    }
    let mut roster: Option<StreamRegistry> = None;
    let mut previous = None;
    for fact in &directory.entries {
        let AnnouncementKind::Register { stream_tag: tag } = &fact.kind else {
            return Err("unexpected publication in the direct R2 registry".into());
        };
        let proof = registration(&fact.evidence()?, path, key, owner)?;
        if stream_tag(&proof.writer.stream)? != *tag || previous.is_some_and(|prior| prior >= tag) {
            return Err("invalid or repeated direct R2 writer binding".into());
        }
        previous = Some(tag);
        if let Some(held) = &mut roster {
            if held.generation != proof.generation || held.creation_id != proof.creation_id {
                return Err("direct R2 registration belongs to another database generation".into());
            }
            held.streams.push(proof.writer);
        } else {
            roster = Some(StreamRegistry {
                creation_id: proof.creation_id,
                generation: proof.generation,
                revision: directory.revision,
                streams: vec![proof.writer],
            });
        }
    }
    let roster = roster.ok_or("direct R2 registry has no writers")?;
    roster.validate()?;
    Ok(roster)
}
