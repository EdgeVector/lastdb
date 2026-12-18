//! `AcceptEntry(E, S) → accept | pending | reject`.
//!
//! A [`SignedEntry`] exists only as a frame whose signature verified over its bytes as
//! received, so these checks start after the signature: the database, the chain, the cited
//! entries, the order value and who may write.
//!
//! # Creation
//!
//! A database is created by one `log.create` frame: signed by the owner, first on the creation
//! stream, citing nothing, and the database id is the hash of the signer and the salt
//! ([`crate::check_creation`]). There is no database key and no creation proof.

use crate::auth::{authorize_data, check_grant};
use crate::entry::SignedEntry;
use crate::frame::{CREATION_STREAM, FIXED_STREAMS};
use crate::grants::{AcceptedMeta, GrantState};
use crate::ids::{DatabaseId, EntryId, NodeKey, SignerStream};
use crate::kinds::EntryKind;
use crate::payload::RecordPosition;
use crate::unified::database_id;

/// No entry may carry an order value at or past this. It is 2100-01-01 in
/// milliseconds. An order value is a time in milliseconds, so a value that far
/// ahead is a clock error or an attack, and it would win every conflict for
/// the rest of the database's life. The limit is far below the point where the
/// store's author clock would overflow, which is about the year 2540.
pub const TIME_LIMIT: u64 = 4_102_444_800_000;

/// Outcome of [`evaluate`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcceptOutcome {
    /// Entry applied (or identical duplicate already held).
    Accept {
        /// Computed entry hash.
        entry_id: EntryId,
        /// True when this was an idempotent duplicate.
        duplicate: bool,
    },
    /// Missing predecessor or unseen `seen` hash — not applied.
    Pending {
        /// Why the entry cannot be applied yet.
        reason: PendingReason,
    },
    /// Rejected; evidence retained when applicable.
    Reject {
        /// Rejection cause.
        reason: RejectReason,
    },
}

/// Pending causes (do not apply).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingReason {
    /// Stream predecessor not yet accepted.
    MissingPredecessor {
        /// Expected prev hash.
        prev: EntryId,
    },
    /// A `seen` hash is not held+accepted.
    MissingSeenHead {
        /// Missing hash.
        entry_id: EntryId,
    },
}

/// Reject causes (do not apply; keep evidence).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// `database_id` does not match S.
    DatabaseMismatch,
    /// Equivocation at this stream seq — stream frozen.
    Equivocation {
        /// Competing entry hash already held.
        held_hash: EntryId,
        /// Incoming entry hash.
        new_hash: EntryId,
    },
    /// Stream already frozen.
    StreamFrozen,
    /// The order value is not above the previous entry of the stream and every
    /// cited entry, or it is at or past [`TIME_LIMIT`].
    Lamport {
        /// The lowest value the entry could carry.
        at_least: u64,
        /// The value the entry carries.
        got: u64,
    },
    /// Writer not authorized (owner kind / grant window).
    Unauthorized(&'static str),
    /// Creation rules violated.
    Creation(&'static str),
    /// Malformed entry fields.
    Malformed(&'static str),
}

/// The head of one device stream: its last accepted entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamHead {
    /// Tip entry hash.
    pub entry_id: EntryId,
    /// Tip seq.
    pub seq: u64,
    /// Tip time.
    pub time: u64,
}

/// Inputs derived from S for the pure AcceptEntry checks (no mutation).
pub struct AcceptContext<'a> {
    /// Database id of S.
    pub database_id: DatabaseId,
    /// Owner from creation, if creation accepted.
    pub owner: Option<NodeKey>,
    /// Stream head for the entry's stream, if any.
    pub stream_head: Option<StreamHead>,
    /// True when this stream is frozen.
    pub stream_paused: bool,
    /// Hash already stored at this exact seq (for duplicate / equivocation).
    pub hash_at_seq: Option<EntryId>,
    /// Lookup accepted entry meta by hash.
    pub lookup: &'a dyn Fn(&EntryId) -> Option<&'a AcceptedMeta>,
    /// Global grant state (already folded into S).
    pub grants: &'a GrantState,
}

/// Run AcceptEntry checks 1–6. Does not mutate S.
///
/// The owner and write-grant members sign direct entries that count. Submit
/// members sign proposals the owner may incorporate.
pub fn evaluate(entry: &SignedEntry, ctx: &AcceptContext<'_>) -> AcceptOutcome {
    let hash = entry.id();
    let h = entry.header();
    if h.database_id != ctx.database_id {
        return reject(RejectReason::DatabaseMismatch);
    }
    if ctx.stream_paused {
        return reject(RejectReason::StreamFrozen);
    }
    // The fixed streams are the owner's alone. The label of a frame on them is closed
    // (`crate::FIXED_STREAMS`); a creation proves its owner by the database id.
    if FIXED_STREAMS.iter().any(|(fixed, _)| *fixed == h.stream)
        && ctx.owner.is_some_and(|owner| owner != h.signer)
    {
        return reject(RejectReason::Unauthorized(
            "only the owner signs on the creation and snapshot streams",
        ));
    }
    if let Some(outcome) = check_chain(h.seq, h.prev, hash, ctx) {
        return outcome;
    }
    if let Some(missing) = missing_seen_head(&h.seen, ctx) {
        return AcceptOutcome::Pending {
            reason: PendingReason::MissingSeenHead { entry_id: missing },
        };
    }
    // The order value is a time set when the write was made. It must be above
    // the previous entry of the stream and every cited entry, and below the
    // far-future limit. Nothing else ties it to the entries before it.
    let at_least = lamport_floor(h.seq, ctx.stream_head, &h.seen, ctx);
    if h.time_ms < at_least || h.time_ms >= TIME_LIMIT {
        return reject(RejectReason::Lamport {
            at_least,
            got: h.time_ms,
        });
    }
    if let Some(reason) = check_auth(entry, ctx) {
        return reject(reason);
    }
    AcceptOutcome::Accept {
        entry_id: hash,
        duplicate: false,
    }
}

fn reject(reason: RejectReason) -> AcceptOutcome {
    AcceptOutcome::Reject { reason }
}

fn check_chain(
    seq: u64,
    prev: EntryId,
    new_hash: EntryId,
    ctx: &AcceptContext<'_>,
) -> Option<AcceptOutcome> {
    if seq < 1 {
        return Some(reject(RejectReason::Malformed("seq must be ≥ 1")));
    }
    if let Some(held) = ctx.hash_at_seq {
        if held == new_hash {
            return Some(AcceptOutcome::Accept {
                entry_id: new_hash,
                duplicate: true,
            });
        }
        return Some(reject(RejectReason::Equivocation {
            held_hash: held,
            new_hash,
        }));
    }
    match ctx.stream_head {
        None => {
            if seq != 1 || prev != EntryId::ZERO {
                return Some(AcceptOutcome::Pending {
                    reason: PendingReason::MissingPredecessor { prev },
                });
            }
        }
        Some(head) => {
            if seq != head.seq + 1 {
                return Some(AcceptOutcome::Pending {
                    reason: PendingReason::MissingPredecessor { prev },
                });
            }
            if prev != head.entry_id {
                return Some(reject(RejectReason::Malformed(
                    "prev does not match stream head",
                )));
            }
        }
    }
    None
}

fn missing_seen_head(seen: &[EntryId], ctx: &AcceptContext<'_>) -> Option<EntryId> {
    seen.iter().find(|h| (ctx.lookup)(h).is_none()).copied()
}

/// The lowest order value an entry may carry: one more than the previous entry
/// of its stream and one more than every entry it cites.
fn lamport_floor(
    seq: u64,
    head: Option<StreamHead>,
    seen: &[EntryId],
    ctx: &AcceptContext<'_>,
) -> u64 {
    let l_prev = if seq == 1 {
        0
    } else {
        head.map_or(0, |h| h.time)
    };
    let mut l_seen = 0u64;
    for h in seen {
        if let Some(meta) = (ctx.lookup)(h) {
            l_seen = l_seen.max(meta.position.time);
        }
    }
    1 + l_prev.max(l_seen)
}

fn check_auth(entry: &SignedEntry, ctx: &AcceptContext<'_>) -> Option<RejectReason> {
    let _ = ctx.grants;
    let h = entry.header();
    let kind = entry.kind();
    if kind != EntryKind::Creation && kind.is_owner_kind() && ctx.owner != Some(h.signer) {
        return Some(RejectReason::Unauthorized(
            "owner kind requires creation owner",
        ));
    }
    match kind {
        EntryKind::Creation => check_creation(entry, ctx),
        EntryKind::Grant => match entry {
            SignedEntry::Grant { body, .. } => check_grant(body),
            _ => Some(RejectReason::Malformed("grant kind mismatch")),
        },
        EntryKind::Data => match entry {
            SignedEntry::Data { body, .. } => authorize_data(entry, body, ctx.owner, ctx.lookup),
            _ => Some(RejectReason::Malformed("data kind mismatch")),
        },
        // Who may sign a label this build does not know is not known here. The signature
        // verified and the chain and the order value were checked above; a holder keeps the
        // frame and applies nothing of it.
        EntryKind::Heads | EntryKind::Snapshot | EntryKind::NotUnderstood => None,
    }
}

fn check_creation(entry: &SignedEntry, ctx: &AcceptContext<'_>) -> Option<RejectReason> {
    let h = entry.header();
    let SignedEntry::Creation { body, .. } = entry else {
        return Some(RejectReason::Malformed("creation kind mismatch"));
    };
    if h.seq != 1 || h.stream != CREATION_STREAM || !h.seen.is_empty() {
        return Some(RejectReason::Creation(
            "a creation is the first entry of the creation stream and cites nothing",
        ));
    }
    if ctx.owner.is_some() {
        return Some(RejectReason::Creation("creation already accepted"));
    }
    if h.database_id != database_id(&body.owner, &body.db_salt) {
        return Some(RejectReason::Creation(
            "the database id is not the id of this owner and salt",
        ));
    }
    None
}

/// Build stream id from an entry header.
#[must_use]
pub fn stream_id_of(entry: &SignedEntry) -> SignerStream {
    let h = entry.header();
    SignerStream {
        signer: h.signer,
        stream: h.stream,
    }
}

/// Position of an entry for LWW / grants.
#[must_use]
pub fn position_of(entry: &SignedEntry) -> RecordPosition {
    let h = entry.header();
    RecordPosition {
        time: h.time_ms,
        signer: h.signer,
        stream: h.stream,
    }
}
