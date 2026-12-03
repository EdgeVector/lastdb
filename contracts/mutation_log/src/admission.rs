//! Admission: may this caller do this in this database, given the birth and the grants.
//!
//! One function, [`admit`], answers for every party that guards a database's log: a relay
//! before it stores or serves anything, and a node before it asks a relay. The reference relay
//! and the Exemem relay (through its `fold/` submodule) both call it, so the two relays cannot
//! admit by different rules. A relay reads its own store (files, or rows) for the birth owner
//! and the grants and passes what it read; how it stores them and what error body it answers
//! with are its own.
//!
//! The rules:
//!
//! - The owner is the node key that signed the birth. It is not a grant, and it may do
//!   everything.
//! - A caller deposits only entries that its own node key signed.
//! - A member holds the strongest role among its grants in force at the time of the call.
//!   `read`, `submit` and `write` all read. `submit` and `write` deposit proposals on the
//!   member's own stream, and nothing else: only the owner signs entries that count. `write`
//!   also puts blobs.
//! - The `any` grant gives every caller `read` while it is in force, and nothing more.
//! - Cleanup (`log.trim`, `blob.drop`), a log segment and the listing of every stream of the
//!   database are the owner's alone.
//! - Before a birth is known, the only thing admitted is the birth itself, from its owner.

use crate::auth::check_grant;
use crate::entry::SignedEntry;
use crate::grant_book::may_propose;
use crate::grants::GrantState;
use crate::ids::NodeKey;
use crate::kinds::{Role, StreamKind};
use crate::DatabasePolicy;

/// What a caller asks to do in one database.
#[derive(Clone, Copy, Debug)]
pub enum Operation<'a> {
    /// Deposit one signed entry (`log.append` of entries).
    Deposit(&'a SignedEntry),
    /// Deposit a proposal that the caller has not signed yet: what a node asks before it signs
    /// or sends one. The answer is the one `Deposit` gives for that proposal.
    Propose,
    /// Commit and sign a record write on this device before it has an entry.
    WriteDirect,
    /// Deposit a log segment (`log.append` of a segment).
    DepositSegment,
    /// Read the log or a blob (`log.read`, `log.streams` of one writer, `blob.get`, `blob.list`).
    Read,
    /// List every stream of the database (`log.streams` with no writer).
    ListStreams,
    /// Put a blob (`blob.put`).
    BlobPut,
    /// Trim a stream behind a snapshot (`log.trim`).
    Trim,
    /// Drop blobs (`blob.drop`).
    BlobDrop,
}

/// Why [`admit`] refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// No birth is known for the database, and the call is not that birth from its owner.
    NoOwner,
    /// Only the owner may do this.
    OwnerOnly,
    /// The entry is not signed by the caller's node key.
    Signer,
    /// The caller's grants in force at the time of the call do not give this.
    Role,
}

/// Whether `caller` may do `operation` at `at_ms` in a database whose birth owner is `owner`
/// (`None`: no birth is known yet) and whose grants are `grants`.
pub fn admit(
    caller: &NodeKey,
    owner: Option<&NodeKey>,
    grants: &GrantState,
    at_ms: u64,
    operation: Operation<'_>,
) -> Result<(), Refused> {
    admit_with_policy(
        caller,
        owner,
        DatabasePolicy::Publisher,
        grants,
        at_ms,
        operation,
    )
}

/// Admission with the publication policy authenticated by the database's birth.
pub fn admit_with_policy(
    caller: &NodeKey,
    owner: Option<&NodeKey>,
    policy: DatabasePolicy,
    grants: &GrantState,
    at_ms: u64,
    operation: Operation<'_>,
) -> Result<(), Refused> {
    if let Operation::Deposit(entry) = operation {
        if entry.header().node_key != *caller {
            return Err(Refused::Signer);
        }
    }
    let Some(owner) = owner else {
        return match operation {
            Operation::Deposit(SignedEntry::Birth { body, .. }) if body.owner == *caller => Ok(()),
            _ => Err(Refused::NoOwner),
        };
    };
    if owner == caller {
        if matches!(operation, Operation::Deposit(SignedEntry::Grant { body, .. })
            if check_grant(body, policy).is_some())
        {
            return Err(Refused::Role);
        }
        return Ok(());
    }
    let role = grants.role_at(caller, at_ms);
    let admitted = match operation {
        Operation::Deposit(SignedEntry::Data { body, .. }) => match policy {
            DatabasePolicy::Publisher => body.stream == StreamKind::Proposal && may_propose(role),
            DatabasePolicy::MultiWriter => {
                body.stream == StreamKind::Direct && role == Some(Role::Write)
            }
        },
        Operation::Deposit(_) => false,
        Operation::Propose => policy == DatabasePolicy::Publisher && may_propose(role),
        Operation::WriteDirect => {
            policy == DatabasePolicy::MultiWriter && role == Some(Role::Write)
        }
        Operation::ListStreams if policy == DatabasePolicy::MultiWriter => {
            grants.role_at(caller, at_ms).is_some()
        }
        Operation::Read => grants.may_read_at(caller, at_ms),
        Operation::BlobPut => role == Some(Role::Write),
        Operation::DepositSegment
        | Operation::ListStreams
        | Operation::Trim
        | Operation::BlobDrop => return Err(Refused::OwnerOnly),
    };
    if admitted {
        Ok(())
    } else {
        Err(Refused::Role)
    }
}
