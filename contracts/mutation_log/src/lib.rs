//! The signed log of LastDB: the entry wire format, signing, and the rules a node applies to an
//! entry it reads.
//!
//! This crate holds the signed entry kinds and their bytes ([`read_frame`], [`SignedEntry`]), the
//! author functions that sign them, **`AcceptEntry(E, S) → accept | pending | reject`**
//! ([`evaluate`]) over Ed25519-signed device streams, and the grant book ([`GrantBook`]). It keeps
//! no state of a database: the node holds the stream heads, the grants and the records in its own
//! store (`lastdb_node`, `log_sync`) and calls these functions. Relays are untrusted transport:
//! which entries count is decided node-side only. What a caller may deposit, read and delete on
//! a relay is one function, [`admit`], which every relay calls. No clock and no I/O.
//!
//! # The unified protocol
//!
//! A signed change is one frame of exact bytes ([`read_frame`], [`author_frame`]):
//! `format(1) ‖ signer(32) ‖ signature(64) ‖ label ‖ 0x00 ‖ header ‖ body`. The format byte is
//! [`FRAME_FORMAT`] (`0x01`: Ed25519, SHA-256 and this layout). The header carries `needs`, a
//! protocol feature level from the one table [`FEATURES`]. A frame that needs a higher level
//! than the reader's ([`THIS_LEVEL`]) reads as one of a label the reader does not know. No build
//! version is signed, so the same content has the same id on every build. Its entry id is
//! `SHA-256(frame)`. One function signs ([`sign_labelled`]) and one verifies, over the bytes as
//! received ([`verify_labelled`]). The six labels and their bodies are in [`FrameBody`]. A
//! database id is [`database_id`], and a database is created by one `log.create` frame
//! ([`author_creation`], [`check_creation`]): no database key and no creation proof. The Unified
//! key rule and the Unified encryption wrapper are the contract crate `unified_crypto`, with the byte
//! vectors `contracts/mutation_log/vectors/keys.json`. The byte vectors of the frames are
//! `contracts/mutation_log/vectors/protocol.json`, written and checked by the
//! `protocol-vectors` program of this crate.
//!
//! A change travels and is stored as its exact frame. The node, the relay protocol and the
//! reference relay hold a [`SignedEntry`]: a frame that verified, read into typed fields, with
//! the bytes of the frame kept ([`SignedEntry::frame`]). Nothing re-encodes an entry. A frame
//! of a label this build does not know still verifies and reads, as
//! [`FrameBody::NotUnderstood`] and as [`SignedEntry::NotUnderstood`]: a holder checks its
//! signature and its chain link, keeps its exact bytes and applies nothing at or after it on
//! its stream ([`SignedEntry::understood`]). A build that knows the label reads on from there.
//!
//! # Who signs what
//!
//! Only the owner signs entries that count: direct data and the
//! owner kinds. A member with a `submit` or `write` grant signs proposals
//! (`log.proposal`), which change nothing until the owner signs a
//! direct entry that names one by its entry id, or a `heads` entry that
//! records it as not accepted. A member's direct entry is refused.
//! Grants only add: a grantee holds the strongest role among its grants still
//! in force, and a grant ends only when its `until_ms` passes. There is no
//! revoke and no early end.
//!
//! # Record LWW payload
//!
//! See [`payload`]: `u16 record_key_len` + key + `value_bytes` (empty = tombstone).
//! Whole-record LWW by `(time, signer, stream)`. The order value
//! `time` is a time in milliseconds set when the write was made.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

mod accept;
mod admission;
mod auth;
mod author;
mod creation;
mod entry;
mod entry_understood;
mod frame;
mod frame_body;
mod grant_book;
mod grant_verify;
mod grants;
mod ids;
mod kinds;
mod labels;
mod named_blobs;
mod payload;
mod proposal;
mod record_key;
pub mod refused_frames;
mod sealed;
mod signature_text;
mod snapshot_body;
mod unified;
mod versions;

pub use accept::{
    evaluate, position_of, stream_id_of, AcceptContext, AcceptOutcome, PendingReason, RejectReason,
    StreamHead, TIME_LIMIT,
};
pub use admission::{admit, Operation, Refused};
pub use author::{
    author_creation_entry, author_data, author_grant, author_heads, author_snapshot,
    grant_renewing, grant_until, AuthorCtx, MAX_AUTHOR_SEEN,
};
#[cfg(feature = "proof-future-label")]
pub use author::{author_data_as_newer, author_proof_future};
pub use creation::{author_creation, check_creation, CreationError, CREATION_TIME};
pub use entry::{
    CreationBody, DataBody, DeviceHead, EntryHeader, EntryReadError, GrantBody, HeadsBody,
    SignedEntry, SnapshotBody, SnapshotThrough,
};
pub use frame::{
    author_frame, label_allowed_on, read_frame, Frame, FrameHeader, CREATION_STREAM, FIXED_STREAMS,
    MAX_SEEN, SNAPSHOT_STREAM,
};
pub use frame_body::FrameBody;
pub use grant_book::{
    may_propose, proposal_may_write, BookGrant, GrantBook, GrantTip, NewestGrant, ProposalBase,
    MIN_RENEWAL_PERIOD_MS,
};
pub use grant_verify::{
    verify_creation, verify_named_snapshot, verify_owner_grant, VerifiedCreation,
};
pub use grants::{AcceptedMeta, GrantState};
pub use ids::{DatabaseId, EntryId, Hex32, IdError, NodeKey, SignerStream, StreamId};
pub use kinds::{EntryKind, Grantee, Role, StreamKind};
pub use labels::{is_label, label, LogLabel, LABEL_MAX, LABEL_MIN};
pub use named_blobs::named_blobs;
pub use payload::{
    decode_record_payload, encode_record_payload, PayloadError, RecordPayload, RecordPosition,
};
pub use proposal::{
    AbsentTag, ExpectAbsent, ExpectRevision, IntentExpected, IntentMutation, IntentStamp,
    ProposalChange, ProposalDocument, ProposalIntent, ProposalKey, ProposalKind, StampTag,
};
pub use record_key::{join_record_key, split_record_key, RANGE_SEPARATOR};
pub use sealed::{pack_hiding_namespace, unpack_hiding_namespace, SealOpener};
pub use signature_text::{decode_signature_b64url, encode_signature_b64url, SignatureTextError};
pub use unified::{
    database_id, entry_id, frame_format, sign_labelled, verify_labelled, FrameError, Labelled,
    FRAME_FORMAT, MAX_AUTHORED_FRAME_BYTES, MAX_FRAME_BYTES,
};
pub use versions::{
    label_feature, level_of, needs_of, reads, Feature, FeatureLevel, FEATURES, FIRST_LEVEL,
    THIS_LEVEL,
};
