//! The directory orders publications. Only path-bound owner signatures establish
//! the inventory, snapshot pointer and writer identities in those publications.

use app_identity_crypto::{hex_lower, VerifyingKey};
use relay_protocol::r2_sync::directory::{stream_tag, AnnouncementKind, Directory};
use relay_protocol::r2_sync::{
    open_object, verify_metadata, LatestSnapshot, ObjectKey, OwnerInventory, StreamRegistry,
};
use serde::de::DeserializeOwned;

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
    let value: OwnerInventory = signed(&fact.evidence()?, path, seed, owner)?;
    value.validate()?;
    if value.revision != directory.revision
        || !matches!(value.databases.as_slice(), [row]
            if row.database_id == crate::personal_identity::database_id(seed))
    {
        return Err("direct R2 inventory does not cover exactly the personal database".into());
    }
    Ok(value)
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
    let value: LatestSnapshot = signed(&fact.evidence()?, path, key, owner)?;
    value.validate()?;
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
    let signer = hex_lower(&owner.to_bytes());
    let mut roster: Option<StreamRegistry> = None;
    let mut previous = None;
    for fact in &directory.entries {
        let AnnouncementKind::Register { stream_tag: tag } = &fact.kind else {
            return Err("unexpected publication in the direct R2 registry".into());
        };
        let mut proof: StreamRegistry = signed(&fact.evidence()?, path, key, owner)?;
        proof.validate()?;
        if proof.revision != 1 || proof.streams.len() != 1 {
            return Err("expected one signed direct R2 writer registration".into());
        }
        let row = &proof.streams[0];
        if row.signer != signer
            || stream_tag(&row.stream)? != *tag
            || previous.is_some_and(|prior| prior >= tag)
        {
            return Err("invalid or repeated direct R2 writer binding".into());
        }
        previous = Some(tag);
        if let Some(held) = &mut roster {
            if held.generation != proof.generation || held.creation_id != proof.creation_id {
                return Err("direct R2 registration belongs to another database generation".into());
            }
            held.streams.append(&mut proof.streams);
        } else {
            roster = Some(proof);
        }
    }
    let mut roster = roster.ok_or("direct R2 registry has no writers")?;
    roster.revision = directory.revision;
    roster.validate()?;
    Ok(roster)
}
