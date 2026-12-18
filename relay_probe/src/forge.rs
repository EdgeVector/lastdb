//! What a node refuses, asked of the node's own rule.
//!
//! A relay is untrusted transport: it stores a data entry without checking its signature, so a
//! real node never puts a forged entry there and no node proof can show one refused. This step
//! hands such entries to `mutation_log::evaluate`, the function the node calls for every entry it
//! reads (`lastdb_node/src/log_sync/personal/verify.rs`), with the context the node builds: the
//! owner from the creation, the stream head, and no grant table. It keeps no state and no rule.
//!
//! 1. The owner's direct entry, as the relay returned it, is accepted (the control).
//! 2. The same frame with one bit of its signature changed is no entry: the node's read of a
//!    frame (`SignedEntry::from_frame`) refuses it for its signature.
//! 3. The same frame with a made-up signature is refused the same way.
//! 4. A direct entry signed by another node key is refused: it needs a cited write grant.
//! 5. A proposal that cites no grant is refused: it needs a submit grant.

use mutation_log::{
    author_data, evaluate, AcceptContext, AcceptOutcome, AcceptedMeta, AuthorCtx, EntryId,
    EntryReadError, FrameError, GrantState, RejectReason, SignedEntry, StreamKind,
};

use crate::chain::{bad_signature_frame, data_body};
use crate::identity::{new_stream, now_ms, Actor};

/// `creation` is the database's creation entry and `first` the first entry of another owner stream,
/// both as a reader got them from the relay.
pub fn prove(creation: &SignedEntry, first: &SignedEntry) -> Result<(), String> {
    let creation_hash = creation.id();
    let creation_meta = AcceptedMeta::of(creation.clone(), true);
    let lookup = |hash: &EntryId| (*hash == creation_hash).then_some(&creation_meta);
    let grants = GrantState::empty();
    let judge = |entry: &SignedEntry| {
        evaluate(
            entry,
            &AcceptContext {
                database_id: creation.header().database_id,
                owner: Some(creation.header().signer),
                stream_head: None,
                stream_paused: false,
                hash_at_seq: None,
                lookup: &lookup,
                grants: &grants,
            },
        )
    };

    match judge(first) {
        AcceptOutcome::Accept {
            duplicate: false, ..
        } => {}
        other => return Err(format!("the owner's entry was not accepted: {other:?}")),
    }

    let tampered = bad_signature_frame(first);
    let forged = mutation_log::refused_frames::with_made_up_signature(first.frame(), 0x41);
    for (what, frame) in [("changed", &tampered), ("made-up", &forged)] {
        match SignedEntry::from_frame(frame) {
            Err(EntryReadError::Invalid(FrameError::BadSignature)) => {}
            other => {
                return Err(format!(
                    "an entry with a {what} signature was not refused for its signature: {other:?}"
                ))
            }
        }
    }

    for (stream, want) in [
        (
            StreamKind::Direct,
            "a direct entry requires a cited write grant",
        ),
        (StreamKind::Proposal, "proposal requires a submit grant"),
    ] {
        let stranger = Actor::generate();
        let ctx = AuthorCtx {
            database_id: creation.header().database_id,
            signer: stranger.signer,
            stream: new_stream(),
            stream_head: None,
            seen: Vec::new(),
            seen_times: Vec::new(),
            time: now_ms(),
        };
        let body = data_body(stream, "k", b"not the owner's", None);
        let entry = author_data(&ctx, &stranger.signing_key, body).map_err(|e| e.to_string())?;
        match judge(&entry) {
            AcceptOutcome::Reject {
                reason: RejectReason::Unauthorized(why),
            } if why == want => {}
            other => {
                return Err(format!(
                    "an entry of a node key with no grant was not refused with {want:?}: {other:?}"
                ))
            }
        }
    }
    Ok(())
}
