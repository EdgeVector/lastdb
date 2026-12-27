//! The directory orders publications. Only path-bound owner signatures establish
//! the inventory, snapshot pointer and writer identities in those publications.

use app_identity_crypto::VerifyingKey;
use cloud_log_storage::directory::{stream_tag, AnnouncementKind, Directory};
use cloud_log_storage::{
    open_object, owner_locator, verify_metadata, verify_metadata_declared, InventoryPointer,
    LatestSnapshot, ObjectKey, OwnerInventory, StreamRegistry,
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
    let AnnouncementKind::Inventory {
        revision,
        inventory_sha256,
        inventory_bytes,
    } = &fact.kind
    else {
        return Err("invalid direct R2 inventory publication".into());
    };
    if *revision != directory.revision {
        return Err("invalid direct R2 inventory publication".into());
    }
    let locator = owner_locator(seed);
    if ObjectKey::owner_inventory(&locator)? != *path {
        return Err("direct R2 inventory belongs to another owner".into());
    }
    let sealed = fact.evidence()?;
    InventoryPointer {
        revision: *revision,
        inventory_sha256: inventory_sha256.clone(),
        inventory_bytes: *inventory_bytes,
    }
    .verify_bytes(&sealed)?;
    let value: OwnerInventory = signed(&sealed, path, seed, owner)?;
    value.validate()?;
    if value.revision != *revision || value.revision != directory.revision {
        return Err("direct R2 directory differs from its signed inventory".into());
    }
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
    _owner: &VerifyingKey,
) -> Result<WriterProof, String> {
    // Each Register fact is signed by the registered writer (owner or granted member).
    let opened =
        open_object(path, key, bytes).map_err(|_| "cannot open direct R2 owner evidence")?;
    let proof = verify_metadata_declared(path, &opened, |proof: &WriterProof| {
        writer_verifying_key(&proof.writer.signer)
    })?;
    let signer = writer_verifying_key(&proof.writer.signer)?;
    proof.validate(&signer)?;
    Ok(proof)
}

fn writer_verifying_key(signer_hex: &str) -> Result<VerifyingKey, String> {
    let bytes = fold_db::hex::hex_decode_array::<32>(signer_hex)
        .ok_or("direct R2 writer signer is not hex")?;
    VerifyingKey::from_bytes(&bytes).map_err(|_| "direct R2 writer signer key is invalid".into())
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
        let AnnouncementKind::Register {
            stream_tag: tag, ..
        } = &fact.kind
        else {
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
