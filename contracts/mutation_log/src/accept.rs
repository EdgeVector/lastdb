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
//! ([`crate::check_creation`]). There is no database key and no birth proof.

use crate::auth::{authorize_data, check_grant};
use crate::entry::SignedEntry;
use crate::frame::CREATION_STREAM;
use crate::grants::{AcceptedMeta, GrantState};
use crate::ids::{DatabaseId, EntryHash, NodeKey, StreamId};
use crate::kinds::EntryKind;
use crate::payload::RecordPosition;
use crate::unified::database_id;

/// No entry may carry an order value at or past this. It is 2100-01-01 in
/// milliseconds. An order value is a time in milliseconds, so a value that far
/// ahead is a clock error or an attack, and it would win every conflict for
/// the rest of the database's life. The limit is far below the point where the
/// store's author clock would overflow, which is about the year 2540.
pub const LAMPORT_LIMIT: u64 = 4_102_444_800_000;

/// Outcome of [`evaluate`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcceptOutcome {
    /// Entry applied (or identical duplicate already held).
    Accept {
        /// Computed entry hash.
        entry_hash: EntryHash,
        /// True when this was an idempotent duplicate.
        duplicate: bool,
    },
    /// Missing predecessor or unseen `seen_heads` hash — not applied.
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
        prev_hash: EntryHash,
    },
    /// A `seen_heads` hash is not held+accepted.
    MissingSeenHead {
        /// Missing hash.
        entry_hash: EntryHash,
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
        held_hash: EntryHash,
        /// Incoming entry hash.
        new_hash: EntryHash,
    },
    /// Stream already frozen.
    StreamFrozen,
    /// The order value is not above the previous entry of the stream and every
    /// cited entry, or it is at or past [`LAMPORT_LIMIT`].
    Lamport {
        /// The lowest value the entry could carry.
        at_least: u64,
        /// The value the entry carries.
        got: u64,
    },
    /// Writer not authorized (publisher kind / grant window).
    Unauthorized(&'static str),
    /// Birth rules violated.
    Birth(&'static str),
    /// Malformed entry fields.
    Malformed(&'static str),
}

/// The head of one device stream: its last accepted entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamHead {
    /// Tip entry hash.
    pub entry_hash: EntryHash,
    /// Tip writer_seq.
    pub writer_seq: u64,
    /// Tip lamport.
    pub lamport: u64,
}

/// Inputs derived from S for the pure AcceptEntry checks (no mutation).
pub struct AcceptContext<'a> {
    /// Database id of S.
    pub database_id: DatabaseId,
    /// Owner from birth, if birth accepted.
    pub owner: Option<NodeKey>,
    /// Stream head for the entry's stream, if any.
    pub stream_head: Option<StreamHead>,
    /// True when this stream is frozen.
    pub stream_frozen: bool,
    /// Hash already stored at this exact seq (for duplicate / equivocation).
    pub hash_at_seq: Option<EntryHash>,
    /// Lookup accepted entry meta by hash.
    pub lookup: &'a dyn Fn(&EntryHash) -> Option<&'a AcceptedMeta>,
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
    if ctx.stream_frozen {
        return reject(RejectReason::StreamFrozen);
    }
    if let Some(outcome) = check_chain(h.writer_seq, h.prev_hash, hash, ctx) {
        return outcome;
    }
    if let Some(missing) = missing_seen_head(&h.seen_heads, ctx) {
        return AcceptOutcome::Pending {
            reason: PendingReason::MissingSeenHead {
                entry_hash: missing,
            },
        };
    }
    // The order value is a time set when the write was made. It must be above
    // the previous entry of the stream and every cited entry, and below the
    // far-future limit. Nothing else ties it to the entries before it.
    let at_least = lamport_floor(h.writer_seq, ctx.stream_head, &h.seen_heads, ctx);
    if h.time < at_least || h.time >= LAMPORT_LIMIT {
        return reject(RejectReason::Lamport {
            at_least,
            got: h.time,
        });
    }
    if let Some(reason) = check_auth(entry, ctx) {
        return reject(reason);
    }
    AcceptOutcome::Accept {
        entry_hash: hash,
        duplicate: false,
    }
}

fn reject(reason: RejectReason) -> AcceptOutcome {
    AcceptOutcome::Reject { reason }
}

fn check_chain(
    writer_seq: u64,
    prev_hash: EntryHash,
    new_hash: EntryHash,
    ctx: &AcceptContext<'_>,
) -> Option<AcceptOutcome> {
    if writer_seq < 1 {
        return Some(reject(RejectReason::Malformed("writer_seq must be ≥ 1")));
    }
    if let Some(held) = ctx.hash_at_seq {
        if held == new_hash {
            return Some(AcceptOutcome::Accept {
                entry_hash: new_hash,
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
            if writer_seq != 1 || prev_hash != EntryHash::ZERO {
                return Some(AcceptOutcome::Pending {
                    reason: PendingReason::MissingPredecessor { prev_hash },
                });
            }
        }
        Some(head) => {
            if writer_seq != head.writer_seq + 1 {
                return Some(AcceptOutcome::Pending {
                    reason: PendingReason::MissingPredecessor { prev_hash },
                });
            }
            if prev_hash != head.entry_hash {
                return Some(reject(RejectReason::Malformed(
                    "prev_hash does not match stream head",
                )));
            }
        }
    }
    None
}

fn missing_seen_head(seen: &[EntryHash], ctx: &AcceptContext<'_>) -> Option<EntryHash> {
    seen.iter().find(|h| (ctx.lookup)(h).is_none()).copied()
}

/// The lowest order value an entry may carry: one more than the previous entry
/// of its stream and one more than every entry it cites.
fn lamport_floor(
    writer_seq: u64,
    head: Option<StreamHead>,
    seen: &[EntryHash],
    ctx: &AcceptContext<'_>,
) -> u64 {
    let l_prev = if writer_seq == 1 {
        0
    } else {
        head.map_or(0, |h| h.lamport)
    };
    let mut l_seen = 0u64;
    for h in seen {
        if let Some(meta) = (ctx.lookup)(h) {
            l_seen = l_seen.max(meta.position.lamport);
        }
    }
    1 + l_prev.max(l_seen)
}

fn check_auth(entry: &SignedEntry, ctx: &AcceptContext<'_>) -> Option<RejectReason> {
    let _ = ctx.grants;
    let h = entry.header();
    let kind = entry.kind();
    if kind != EntryKind::Birth && kind.is_publisher_kind() && ctx.owner != Some(h.node_key) {
        return Some(RejectReason::Unauthorized(
            "publisher kind requires birth owner",
        ));
    }
    match kind {
        EntryKind::Birth => check_birth(entry, ctx),
        EntryKind::Grant => match entry {
            SignedEntry::Grant { body, .. } => check_grant(body),
            _ => Some(RejectReason::Malformed("grant kind mismatch")),
        },
        EntryKind::Data => match entry {
            SignedEntry::Data { body, .. } => authorize_data(entry, body, ctx.owner, ctx.lookup),
            _ => Some(RejectReason::Malformed("data kind mismatch")),
        },
        EntryKind::Heads | EntryKind::Snapshot => None,
        // Who may sign a label this build does not know is not known here. The signature
        // verified and the chain and the order value were checked above; a holder keeps the
        // frame and applies nothing of it.
        EntryKind::NotUnderstood => None,
    }
}

fn check_birth(entry: &SignedEntry, ctx: &AcceptContext<'_>) -> Option<RejectReason> {
    let h = entry.header();
    let SignedEntry::Birth { body, .. } = entry else {
        return Some(RejectReason::Malformed("birth kind mismatch"));
    };
    if h.writer_seq != 1 || h.device_id != CREATION_STREAM || !h.seen_heads.is_empty() {
        return Some(RejectReason::Birth(
            "a creation is the first entry of the creation stream and cites nothing",
        ));
    }
    if ctx.owner.is_some() {
        return Some(RejectReason::Birth("birth already accepted"));
    }
    if h.database_id != database_id(&body.owner, &body.db_salt) {
        return Some(RejectReason::Birth(
            "the database id is not the id of this owner and salt",
        ));
    }
    None
}

/// Build stream id from an entry header.
#[must_use]
pub fn stream_id_of(entry: &SignedEntry) -> StreamId {
    let h = entry.header();
    StreamId {
        node_key: h.node_key,
        device_id: h.device_id,
    }
}

/// Position of an entry for LWW / grants.
#[must_use]
pub fn position_of(entry: &SignedEntry) -> RecordPosition {
    let h = entry.header();
    RecordPosition {
        lamport: h.time,
        node_key: h.node_key,
        device_id: h.device_id,
    }
}
