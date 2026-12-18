//! Author helpers: assign chain fields, sign one frame, and return its typed entry.

use app_identity_crypto::SigningKey;

use std::sync::Arc;

use crate::accept::StreamHead;
use crate::creation::author_creation;
use crate::entry::{DataBody, DeviceHead, GrantBody, SignedEntry, SnapshotBody};
use crate::frame::{author_frame, Frame, FrameHeader, MAX_SEEN};
use crate::frame_body::FrameBody;
use crate::ids::{DatabaseId, EntryId, Hex32, NodeKey, StreamId};
use crate::kinds::{Grantee, Role, StreamKind};
use crate::unified::{entry_id, FrameError};
use crate::versions::{needs_of, FeatureLevel};

/// Maximum causal heads [`AuthorCtx::cite`] attaches to an authored entry: the most a frame may
/// cite ([`MAX_SEEN`]), read and written.
pub const MAX_AUTHOR_SEEN: usize = MAX_SEEN;

/// Inputs shared by every author helper.
#[derive(Clone, Debug)]
pub struct AuthorCtx {
    /// Database id.
    pub database_id: DatabaseId,
    /// Writer public key (must match `signing_key`).
    pub signer: NodeKey,
    /// Device stream id.
    pub stream: StreamId,
    /// Current stream head (`None` for seq 1).
    pub stream_head: Option<StreamHead>,
    /// Seen head hashes (will be sorted in signed bytes).
    pub seen: Vec<EntryId>,
    /// Lamports of those seen heads (same order as `seen`).
    pub seen_times: Vec<u64>,
    /// The time the write was made, in milliseconds (caller-supplied; no clock
    /// in this crate). It is the entry's order value unless the stream or a
    /// cited entry is already above it.
    pub time: u64,
}

impl AuthorCtx {
    /// Sequence number the next author helper assigns.
    #[must_use]
    pub fn next_seq(&self) -> u64 {
        self.stream_head.map_or(1, |head| head.seq + 1)
    }

    /// Record a causal dependency `(hash, time)`, deduplicating `hash` and
    /// keeping `seen.len() <= MAX_AUTHOR_SEEN`.
    pub fn cite(&mut self, hash: EntryId, time: u64) {
        if let Some(idx) = self.seen.iter().position(|h| *h == hash) {
            if let Some(slot) = self.seen_times.get_mut(idx) {
                *slot = (*slot).max(time);
            }
            return;
        }
        if self.seen.len() < MAX_AUTHOR_SEEN {
            self.seen.push(hash);
            self.seen_times.push(time);
        } else if let Some(slot) = self.seen_times.first_mut() {
            *slot = (*slot).max(time);
        }
    }

    /// The header of the next change of the stream, for a change that needs `needs`.
    fn header(&self, needs: FeatureLevel) -> FrameHeader {
        let (seq, prev, prev_time) = match self.stream_head {
            None => (1, EntryId::ZERO, 0),
            Some(h) => (h.seq + 1, h.entry_id, h.time),
        };
        // The larger of the clock and one more than the highest value seen, so
        // an entry made after another is always above it, and a value stays a
        // time in milliseconds.
        let time = next_time(prev_time, self.seen_times.iter().copied()).max(self.time);
        let mut seen = self.seen.clone();
        seen.sort();
        FrameHeader {
            signer: self.signer,
            database: self.database_id,
            stream: self.stream,
            seq,
            prev,
            time_ms: time,
            needs,
            seen,
        }
    }

    /// Sign one change at the next position of the stream and return its typed entry. Its
    /// `needs` comes from the table of the contract, by the features its body uses: no caller
    /// passes one.
    fn sign(&self, signing_key: &SigningKey, body: FrameBody) -> Result<SignedEntry, FrameError> {
        let needs = needs_of(&body.features());
        self.sign_with(signing_key, needs, body)
    }

    fn sign_with(
        &self,
        signing_key: &SigningKey,
        needs: FeatureLevel,
        body: FrameBody,
    ) -> Result<SignedEntry, FrameError> {
        let header = self.header(needs);
        let bytes = author_frame(signing_key, &header, &body)?;
        typed(header, body, bytes)
    }
}

/// The typed entry of a frame this process just signed. The frame is not verified again.
fn typed(header: FrameHeader, body: FrameBody, bytes: Vec<u8>) -> Result<SignedEntry, FrameError> {
    let signature = bytes
        .get(33..97)
        .and_then(|raw| <[u8; 64]>::try_from(raw).ok())
        .ok_or(FrameError::Short)?;
    let frame = Frame {
        id: entry_id(&bytes),
        header,
        signature,
        body,
    };
    Ok(SignedEntry::of_frame(frame, Arc::from(bytes)))
}

/// One more than the highest order value among the previous entry of the stream and the cited
/// entries.
fn next_time(prev_time: u64, seen_times: impl Iterator<Item = u64>) -> u64 {
    1 + seen_times.fold(prev_time, u64::max)
}

/// Author the creation of the database of `owner` with `salt`: one `log.create` frame on the
/// creation stream. The database id is in the header of the entry. The frame is the same bytes
/// on every run.
pub fn author_creation_entry(owner: &SigningKey, salt: Hex32) -> Result<SignedEntry, FrameError> {
    let (_, bytes) = author_creation(owner, salt)?;
    SignedEntry::from_frame(&bytes).map_err(|_| FrameError::BadLabel)
}

/// Author a direct or proposal data entry. The payload of a proposal is
/// `one_time_public(32) ‖ sealed`; a proposal names no file and accepts no proposal.
pub fn author_data(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    body: DataBody,
) -> Result<SignedEntry, FrameError> {
    ctx.sign(signing_key, data_frame_body(body)?)
}

/// Proof builds only: author a data entry as a newer LastDB would that puts a later addition
/// in it. The label and the body are those of [`author_data`]; `needs` is the level of the
/// proof feature ([`crate::Feature::ProofFuture`]), above every release level, so a release
/// keeps the entry and waits at it.
#[cfg(feature = "proof-future-label")]
pub fn author_data_as_newer(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    body: DataBody,
) -> Result<SignedEntry, FrameError> {
    let needs = crate::versions::level_of(crate::versions::Feature::ProofFuture);
    ctx.sign_with(signing_key, needs, data_frame_body(body)?)
}

/// The frame body of a direct or proposal data entry.
fn data_frame_body(body: DataBody) -> Result<FrameBody, FrameError> {
    let malformed = |what: &'static str| FrameError::Malformed {
        label: crate::labels::label::LOG_PROPOSAL.to_owned(),
        what,
    };
    Ok(match body.stream {
        StreamKind::Direct => FrameBody::Data {
            file: body.file,
            proposal: body.incorporated_from,
            sealed: body.payload,
        },
        StreamKind::Proposal => {
            if body.file.is_some() || body.incorporated_from.is_some() {
                return Err(malformed(
                    "a proposal names no file and accepts no proposal",
                ));
            }
            let (one_time_public, sealed) = body
                .payload
                .split_first_chunk::<32>()
                .ok_or_else(|| malformed("the body is not complete"))?;
            FrameBody::Proposal {
                one_time_public: Hex32::from_bytes(*one_time_public),
                sealed: sealed.to_vec(),
            }
        }
    })
}

/// Author a grant entry.
pub fn author_grant(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    body: GrantBody,
) -> Result<SignedEntry, FrameError> {
    ctx.sign(signing_key, FrameBody::Grant(body))
}

/// Author a heads attestation. The heads are written ascending by stream; two heads of one
/// stream are refused.
pub fn author_heads(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    mut heads: Vec<DeviceHead>,
) -> Result<SignedEntry, FrameError> {
    heads.sort_by_key(|head| head.stream);
    ctx.sign(signing_key, FrameBody::Heads(heads))
}

/// Author a snapshot entry. The positions are sorted by signer and device.
pub fn author_snapshot(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    mut body: SnapshotBody,
) -> Result<SignedEntry, FrameError> {
    body.through
        .sort_by_key(|position| position.stream_id(ctx.signer));
    ctx.sign(signing_key, FrameBody::Snapshot(body))
}

/// Author an entry of the label that only a proof build knows
/// ([`crate::label::LOG_PROOF_FUTURE`]), with `body` as its opaque bytes.
#[cfg(feature = "proof-future-label")]
pub fn author_proof_future(
    ctx: &AuthorCtx,
    signing_key: &SigningKey,
    body: Vec<u8>,
) -> Result<SignedEntry, FrameError> {
    let label = crate::labels::label::LOG_PROOF_FUTURE.to_owned();
    ctx.sign(signing_key, FrameBody::NotUnderstood { label, body })
}

/// Convenience: a grant that ends at `until_ms` (exclusive). Every grant has an end.
#[must_use]
pub fn grant_until(grantee: Grantee, role: Role, until_ms: u64) -> GrantBody {
    GrantBody {
        grantee,
        role,
        until_ms,
        renew_until_ms: None,
    }
}

/// Convenience: a grant that ends at `until_ms` and that owner devices renew
/// while `renew_until_ms` is ahead. A relay checks only `until_ms`.
#[must_use]
pub fn grant_renewing(
    grantee: Grantee,
    role: Role,
    until_ms: u64,
    renew_until_ms: u64,
) -> GrantBody {
    GrantBody {
        renew_until_ms: Some(renew_until_ms),
        ..grant_until(grantee, role, until_ms)
    }
}
