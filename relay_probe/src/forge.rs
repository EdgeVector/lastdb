//! What a node refuses, asked of the node's own rule.
//!
//! A relay is untrusted transport: it stores a data entry without checking its signature, so a
//! real node never puts a forged entry there and no node proof can show one refused. This step
//! hands such entries to `mutation_log::evaluate`, the function the node calls for every entry it
//! reads (`lastdb_node/src/log_sync/personal/verify.rs`), with the context the node builds: the
//! owner from the birth, the stream head, and no grant table. It keeps no state and no rule.
//!
//! 1. The publisher's direct entry, as the relay returned it, is accepted (the control).
//! 2. The same entry with one character of its signature changed is refused: signature.
//! 3. The same entry with a made-up signature is refused: signature.
//! 4. A direct entry signed by another node key is refused: only the publisher signs those.
//! 5. A proposal that cites no grant is refused: it needs a submit or write grant.

use mutation_log::{
    author_data, data_record, entry_hash, evaluate, AcceptContext, AcceptOutcome, AcceptedMeta,
    AuthorCtx, EntryHash, GrantState, RejectReason, SignedEntry, StreamKind,
};

use crate::grants::tamper_signature;
use crate::identity::{new_device_id, now_ms, Actor};

/// `birth` is the database's birth entry and `first` the first entry of another publisher stream,
/// both as a reader got them from the relay.
pub fn prove(birth: &SignedEntry, first: &SignedEntry) -> Result<(), String> {
    let birth_hash = entry_hash(birth).map_err(|e| e.to_string())?;
    let birth_meta = AcceptedMeta::of(birth.clone(), true);
    let lookup = |hash: &EntryHash| (*hash == birth_hash).then_some(&birth_meta);
    let grants = GrantState::empty();
    let judge = |entry: &SignedEntry| {
        evaluate(
            entry,
            &AcceptContext {
                database_id: birth.header().database_id,
                policy: birth.database_policy(),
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

    let mut tampered = first.clone();
    tamper_signature(&mut tampered);
    let mut forged = first.clone();
    forged.header_mut().signature = "A".repeat(86);
    for (what, entry) in [("changed", &tampered), ("made-up", &forged)] {
        match judge(entry) {
            AcceptOutcome::Reject {
                reason: RejectReason::Signature(_),
            } => {}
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
            "only the publisher signs direct entries",
        ),
        (
            StreamKind::Proposal,
            "proposal requires submit or write grant",
        ),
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
        let body = data_record(stream, "relay_probe_forge", "k", b"not the publisher's");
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
