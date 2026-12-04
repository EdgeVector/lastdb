//! Check one entry of another stream before it is applied.
//!
//! The check is `AcceptEntry` of `mutation_log`, with a context made of this
//! node's own rows: the stream head, the owner, and the entries the entry cites.
//!
//! Every database, on an owner device and on a member's replica, counts the
//! owner's entries: data, grants, decisions (`heads`), snapshots, relay lists and
//! blob deletes. A member's entry is a proposal, which counts for nothing until an
//! owner device accepts it. The cited entries come from the store's rows (`cited`)
//! and the birth. An entry that cites one this node does not hold yet waits.
//!
//! A database with no grants runs the same check: only its owner's key signs
//! entries that count, and an entry of any other key is refused.

use std::collections::HashMap;

use mutation_log::{
    evaluate, AcceptContext, AcceptOutcome, AcceptedMeta, EntryHash, GrantState, NodeKey,
    PendingReason, RejectReason, SignedEntry, StreamHead, StreamKind, SEALED_NAMESPACE,
};

use super::Ctx;

/// What the check says about an entry.
pub(super) enum Verdict {
    /// The entry follows the head and is valid. `hash` is its entry hash.
    Next { hash: EntryHash },
    /// The entry carries a valid signature on this stream and is not valid, so no entry of
    /// the stream after it can be trusted. The stream is frozen.
    Refused(String),
    /// The entry cites an entry this node does not hold yet. Nothing is written,
    /// and the stream is read again once more streams are listed.
    Wait,
}

/// Check `entry`, which must be the entry after `head` on the stream of `device` (hex) of
/// `writer`, against the entries it cites (`cited`, by hash, the birth among them).
///
/// Only an entry with a valid signature on an owner stream at the expected sequence may freeze
/// an owner stream (`Verdict::Refused`). On a non-publisher member stream, relays do not verify
/// `Data` signatures while authenticating appends to the member's own stream, so bad signatures,
/// encode errors, or database mismatches freeze only that member stream instead of halting sync.
pub(super) fn check(
    ctx: &Ctx<'_>,
    writer: &str,
    device: &str,
    head: Option<StreamHead>,
    entry: &SignedEntry,
    cited: &HashMap<EntryHash, AcceptedMeta>,
) -> Result<Verdict, String> {
    same_stream(ctx, writer, device, entry)?;
    let member_stream = writer != ctx.publisher_hex;
    let lookup = |hash: &EntryHash| cited.get(hash);
    match evaluate(entry, &context(ctx, head, &lookup)) {
        AcceptOutcome::Accept {
            entry_hash,
            duplicate: false,
        } => Ok(match refusal(entry, ctx.owner_key()) {
            Some(reason) => refused(reason),
            None => Verdict::Next { hash: entry_hash },
        }),
        AcceptOutcome::Pending {
            reason: PendingReason::MissingSeenHead { .. },
        } => Ok(Verdict::Wait),
        AcceptOutcome::Pending {
            reason: PendingReason::BundleBlob { .. },
        } => Ok(refused("a database takes no bundle entries")),
        outcome => otherwise(outcome, member_stream),
    }
}

/// Why an entry that passed `AcceptEntry` has no place in a stream of the
/// database, if it has none. The owner signs every kind but a proposal; a member
/// signs only proposals. A bundle and a schema entry of the old format are refused.
fn refusal(entry: &SignedEntry, owner: NodeKey) -> Option<&'static str> {
    let by_owner = entry.header().node_key == owner;
    match entry {
        SignedEntry::Data { body, .. } if by_owner => (body.stream != StreamKind::Direct
            || body.namespace != SEALED_NAMESPACE)
            .then_some("an owner data entry is not a sealed direct entry"),
        SignedEntry::Data { body, .. } => (body.stream == StreamKind::Direct
            && body.namespace != SEALED_NAMESPACE)
            .then_some("a member's direct entry must be sealed"),
        SignedEntry::Grant { .. }
        | SignedEntry::Heads { .. }
        | SignedEntry::Snapshot { .. }
        | SignedEntry::Relays { .. }
        | SignedEntry::BlobDelete { .. }
            if by_owner =>
        {
            None
        }
        _ => Some("an entry of this kind has no place in a stream of this database"),
    }
}

fn same_stream(
    ctx: &Ctx<'_>,
    writer: &str,
    device: &str,
    entry: &SignedEntry,
) -> Result<(), String> {
    let header = entry.header();
    if header.database_id != ctx.database
        || header.node_key.to_hex() != writer
        || header.device_id.to_hex() != device
    {
        return Err("the relay returned an entry for another database or stream".into());
    }
    Ok(())
}

fn context<'a>(
    ctx: &Ctx<'_>,
    head: Option<StreamHead>,
    lookup: &'a dyn Fn(&EntryHash) -> Option<&'a AcceptedMeta>,
) -> AcceptContext<'a> {
    static NO_GRANTS: std::sync::LazyLock<GrantState> = std::sync::LazyLock::new(GrantState::empty);
    AcceptContext {
        database_id: ctx.database,
        owner: Some(ctx.birth_entry.header().node_key),
        stream_head: head,
        stream_frozen: false,
        hash_at_seq: None,
        lookup,
        grants: &NO_GRANTS,
    }
}

/// The verdict of an outcome that is not an accepted new entry.
fn otherwise(outcome: AcceptOutcome, member_stream: bool) -> Result<Verdict, String> {
    match outcome {
        AcceptOutcome::Accept { .. } => Err("an entry that follows the head is a duplicate".into()),
        // A relay page is contiguous from the head, so a missing predecessor
        // means the relay served the wrong entry, which is not the stream's fault.
        AcceptOutcome::Pending { reason } => {
            Err(format!("a stream entry is out of place: {reason:?}"))
        }
        AcceptOutcome::Reject {
            reason:
                reason @ (RejectReason::Signature(_)
                | RejectReason::Encode(_)
                | RejectReason::DatabaseMismatch),
        } if !member_stream => Err(format!(
            "the relay returned an unverified entry: {reason:?}"
        )),
        AcceptOutcome::Reject { reason } => Ok(refused(&format!("{reason:?}"))),
    }
}

fn refused(reason: &str) -> Verdict {
    Verdict::Refused(reason.to_owned())
}
