//! Owner-signature checks for the entries a relay acts on: the creation and the grants it folds
//! into its grant index, and the snapshot entry a cleanup call names.

use crate::{
    database_id, DatabaseId, EntryId, Grantee, Hex32, NodeKey, Role, SignedEntry, SnapshotBody,
    StreamId, CREATION_STREAM,
};

/// Database identity established by its signed creation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedCreation {
    /// Owner named by the database key.
    pub owner: NodeKey,
    /// Salt in the database key's creation proof.
    pub db_salt: Hex32,
}

/// Verify a `creation` entry: entry signature, owner == signer, genesis position, and db-key creation proof.
pub fn verify_creation(
    db: &DatabaseId,
    entry: &SignedEntry,
) -> Result<VerifiedCreation, &'static str> {
    let SignedEntry::Creation { header, body, .. } = entry else {
        return Err("entries.kind");
    };
    if header.database_id != *db {
        return Err("entries.database_id");
    }
    if header.signer != body.owner {
        return Err("entries.signer");
    }
    if header.seq != 1 {
        return Err("entries.seq");
    }
    if header.prev != EntryId::ZERO {
        return Err("entries.prev");
    }
    if header.stream != CREATION_STREAM || !header.seen.is_empty() {
        return Err("entries.stream");
    }
    if *db != database_id(&body.owner, &body.db_salt) {
        return Err("entries.database_id");
    }
    Ok(VerifiedCreation {
        owner: body.owner,
        db_salt: body.db_salt,
    })
}

/// Verify a `grant` entry is signed by the database owner and carries a valid role.
pub fn verify_owner_grant(
    db: &DatabaseId,
    owner: &NodeKey,
    entry: &SignedEntry,
) -> Result<(), &'static str> {
    let SignedEntry::Grant { header, body, .. } = entry else {
        return Err("entries.kind");
    };
    if header.database_id != *db {
        return Err("entries.database_id");
    }
    if header.signer != *owner {
        return Err("entries.signer");
    }
    if body.grantee == Grantee::Any && body.role != Role::Read {
        return Err("grants.any.role");
    }
    Ok(())
}

/// Verify the stored `snapshot` entry that a `log.trim` or a `blob.drop` names by its place: its
/// signature, its kind, and that it is the entry of `owner` at `(device, seq)` in `db`.
/// A relay acts on the body of this entry and on nothing else a request claims about it. The
/// error is the field a relay refuses with (400 `invalid_request`).
pub fn verify_named_snapshot<'a>(
    db: &DatabaseId,
    owner: &NodeKey,
    device: &StreamId,
    seq: u64,
    entry: &'a SignedEntry,
) -> Result<&'a SnapshotBody, &'static str> {
    let SignedEntry::Snapshot { header, body, .. } = entry else {
        return Err("kind");
    };
    if header.seq != seq
        || header.signer != *owner
        || header.database_id != *db
        || header.stream != *device
    {
        return Err("kind");
    }
    Ok(body)
}
