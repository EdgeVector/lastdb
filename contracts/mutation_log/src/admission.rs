//! Admission: may this caller do this in this database, given the creation and the grants.
//!
//! One function, [`admit`], answers for every party that guards a database's log: a relay
//! before it stores or serves anything, and a node before it asks a relay. The reference relay
//! and the LastDB Cloud relay (through its `fold/` submodule) both call it, so the two relays cannot
//! admit by different rules. A relay reads its own store (files, or rows) for the creation owner
//! and the grants and passes what it read; how it stores them and what error body it answers
//! with are its own.
//!
//! The rules:
//!
//! - The owner is the node key that signed the creation. It is not a grant, and it may do
//!   everything.
//! - A caller deposits only entries that its own node key signed.
//! - A member holds the strongest role among its grants in force at the time of the call.
//!   `read` reads. `submit` deposits proposals on the member's own stream. `write` deposits
//!   direct entries on the member's own stream and puts blobs. A write member may still deposit
//!   proposals it already signed under submit, so a promotion does not block the device stream.
//!   No grant means no writes.
//! - The `any` grant gives every caller `read` while it is in force, and nothing more.
//! - Stream discovery lists every stream when the caller may read: every member holding a
//!   write grant has a discoverable direct stream, and every submit member a proposal stream.
//! - Cleanup (`log.trim`, `blob.drop`) and a log segment are the owner's alone.
//! - Before a creation is known, the only thing admitted is the creation itself, from its owner.
//! - A relay keeps what it does not understand. A frame of a kind this build does not know (a
//!   label a newer LastDB wrote) is deposited by the callers that deposit direct entries: the
//!   owner, and a member whose grant in force is `write`. Its signature and its place in the
//!   stream are checked as for every entry; its body is not read. A caller with no `write`
//!   grant is refused, as for a direct entry. Older devices read the frame from the relay and
//!   pause at it, so the relay must store it.
//! - A frame of a format this build does not know (`crate::FrameError::UnknownFormat`) cannot be
//!   verified or placed in a stream, so it never reaches [`admit`]: a relay refuses it when it
//!   reads the request.

use crate::auth::check_grant;
use crate::entry::SignedEntry;
use crate::grant_book::may_propose;
use crate::grants::GrantState;
use crate::ids::NodeKey;
use crate::kinds::{Role, StreamKind};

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
    /// No creation is known for the database, and the call is not that creation from its owner.
    NoOwner,
    /// Only the owner may do this.
    OwnerOnly,
    /// The entry is not signed by the caller's node key.
    Signer,
    /// The caller's grants in force at the time of the call do not give this.
    Role,
}

/// Whether `caller` may do `operation` at `at_ms` in a database whose creation owner is `owner`
/// (`None`: no creation is known yet) and whose grants are `grants`.
pub fn admit(
    caller: &NodeKey,
    owner: Option<&NodeKey>,
    grants: &GrantState,
    at_ms: u64,
    operation: Operation<'_>,
) -> Result<(), Refused> {
    if let Operation::Deposit(entry) = operation {
        if entry.header().signer != *caller {
            return Err(Refused::Signer);
        }
    }
    let Some(owner) = owner else {
        return match operation {
            Operation::Deposit(SignedEntry::Creation { body, .. }) if body.owner == *caller => {
                Ok(())
            }
            _ => Err(Refused::NoOwner),
        };
    };
    if owner == caller {
        if matches!(operation, Operation::Deposit(SignedEntry::Grant { body, .. })
            if check_grant(body).is_some())
        {
            return Err(Refused::Role);
        }
        return Ok(());
    }
    let role = grants.role_at(caller, at_ms);
    let admitted = match operation {
        Operation::Deposit(SignedEntry::Data { body, .. }) => match body.stream {
            StreamKind::Direct => role == Some(Role::Write),
            // Submit authors proposals; write may finish uploading ones signed under submit.
            StreamKind::Proposal => matches!(role, Some(Role::Submit | Role::Write)),
        },
        // A kind this build does not know is deposited as a direct entry is: under `write`.
        Operation::Deposit(SignedEntry::NotUnderstood { .. })
        | Operation::WriteDirect
        | Operation::BlobPut => role == Some(Role::Write),
        Operation::Deposit(_) => false,
        Operation::Propose => may_propose(role),
        Operation::ListStreams | Operation::Read => grants.may_read_at(caller, at_ms),
        Operation::DepositSegment | Operation::Trim | Operation::BlobDrop => {
            return Err(Refused::OwnerOnly);
        }
    };
    if admitted {
        Ok(())
    } else {
        Err(Refused::Role)
    }
}
