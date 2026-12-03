//! Publisher-signature checks for the entries a relay acts on: the birth and the grants it folds
//! into its grant index, and the snapshot entry a cleanup call names.

use crate::{
    verify_birth_signature, verify_entry_signature, DatabaseId, DeviceId, EntryHash, Grantee,
    Hex32, NodeKey, Role, SignedEntry, SnapshotBody,
};

/// Database identity established by its signed birth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedBirth {
    /// Publisher named by the database key.
    pub owner: NodeKey,
    /// Salt in the database key's birth proof.
    pub db_salt: Hex32,
    /// Publication policy authenticated by the database and owner keys.
    pub policy: crate::DatabasePolicy,
}

/// Verify a `birth` entry: entry signature, owner == signer, genesis position, and db-key birth proof.
pub fn verify_birth(db: &DatabaseId, entry: &SignedEntry) -> Result<VerifiedBirth, &'static str> {
    let SignedEntry::Birth { header, body, .. } = entry else {
        return Err("entries.kind");
    };
    if header.database_id != *db {
        return Err("entries.database_id");
    }
    if header.node_key != body.owner {
        return Err("entries.node_key");
    }
    if header.writer_seq != 1 {
        return Err("entries.writer_seq");
    }
    if header.prev_hash != EntryHash::ZERO {
        return Err("entries.prev_hash");
    }
    verify_entry_signature(entry).map_err(|_| "entries.signature")?;
    verify_birth_signature(
        *db,
        body.owner,
        body.db_salt,
        &body.birth_signature,
        body.policy,
    )
    .map_err(|_| "entries.birth_signature")?;
    Ok(VerifiedBirth {
        owner: body.owner,
        db_salt: body.db_salt,
        policy: body.policy,
    })
}

/// Verify a `grant` entry is signed by the database publisher and carries a valid role.
pub fn verify_publisher_grant(
    db: &DatabaseId,
    publisher: &NodeKey,
    entry: &SignedEntry,
) -> Result<(), &'static str> {
    let SignedEntry::Grant { header, body, .. } = entry else {
        return Err("entries.kind");
    };
    if header.database_id != *db {
        return Err("entries.database_id");
    }
    if header.node_key != *publisher {
        return Err("entries.node_key");
    }
    if body.grantee == Grantee::Any && body.role != Role::Read {
        return Err("grants.any.role");
    }
    verify_entry_signature(entry).map_err(|_| "entries.signature")
}

/// Verify the stored `snapshot` entry that a `log.trim` or a `blob.drop` names by its place: its
/// signature, its kind, and that it is the entry of `publisher` at `(device, writer_seq)` in `db`.
/// A relay acts on the body of this entry and on nothing else a request claims about it. The
/// error is the field a relay refuses with (400 `invalid_request`).
pub fn verify_named_snapshot<'a>(
    db: &DatabaseId,
    publisher: &NodeKey,
    device: &DeviceId,
    writer_seq: u64,
    entry: &'a SignedEntry,
) -> Result<&'a SnapshotBody, &'static str> {
    verify_entry_signature(entry).map_err(|_| "signature")?;
    let SignedEntry::Snapshot { header, body, .. } = entry else {
        return Err("kind");
    };
    if header.writer_seq != writer_seq
        || header.node_key != *publisher
        || header.database_id != *db
        || header.device_id != *device
    {
        return Err("kind");
    }
    Ok(body)
}
