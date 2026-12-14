//! What a node refuses, asked of the node's own rule.
//!
//! A relay is untrusted transport: it stores a data entry without checking its signature, so a
//! real node never puts a forged entry there and no node proof can show one refused. This step
//! hands such entries to `mutation_log::evaluate`, the function the node calls for every entry it
//! reads (`lastdb_node/src/log_sync/personal/verify.rs`), with the context the node builds: the
//! owner from the birth, the stream head, and no grant table. It keeps no state and no rule.
//!
//! 1. The publisher's direct entry, as the relay returned it, is accepted (the control).
//! 2. The same frame with one bit of its signature changed is no entry: the node's read of a
//!    frame (`SignedEntry::from_frame`) refuses it for its signature.
//! 3. The same frame with a made-up signature is refused the same way.
//! 4. A direct entry signed by another node key is refused: it needs a cited write grant.
//! 5. A proposal that cites no grant is refused: it needs a submit grant.

use mutation_log::{
    author_data, evaluate, AcceptContext, AcceptOutcome, AcceptedMeta, AuthorCtx, EntryHash,
    EntryReadError, FrameError, GrantState, RejectReason, SignedEntry, StreamKind,
};

use crate::chain::{bad_signature_frame, data_body};
use crate::identity::{new_device_id, now_ms, Actor};

/// `birth` is the database's birth entry and `first` the first entry of another publisher stream,
/// both as a reader got them from the relay.
pub fn prove(birth: &SignedEntry, first: &SignedEntry) -> Result<(), String> {
    let birth_hash = birth.id();
    let birth_meta = AcceptedMeta::of(birth.clone(), true);
    let lookup = |hash: &EntryHash| (*hash == birth_hash).then_some(&birth_meta);
    let grants = GrantState::empty();
    let judge = |entry: &SignedEntry| {
        evaluate(
            entry,
            &AcceptContext {
                database_id: birth.header().database_id,
                owner: Some(birth.header().node_key),
                stream_head: None,
                stream_frozen: false,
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
        other => return Err(format!("the publisher's entry was not accepted: {other:?}")),
    }

    let tampered = bad_signature_frame(first);
    let mut forged = first.frame().to_vec();
    if let Some(signature) = forged.get_mut(32..96) {
        signature.fill(0x41);
    }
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
            database_id: birth.header().database_id,
            node_key: stranger.node_key,
            device_id: new_device_id(),
            stream_head: None,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: now_ms(),
        };
        let body = data_body(stream, "k", b"not the publisher's", None);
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
