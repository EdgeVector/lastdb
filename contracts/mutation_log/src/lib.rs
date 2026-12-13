//! The signed log of LastDB: the entry wire format, signing, and the rules a node applies to an
//! entry it reads.
//!
//! This crate holds the signed entry kinds and their bytes ([`encode`], [`SignedEntry`]), the
//! author functions that sign them, **`AcceptEntry(E, S) → accept | pending | reject`**
//! ([`evaluate`]) over Ed25519-signed device streams, and the grant book ([`GrantBook`]). It keeps
//! no state of a database: the node holds the stream heads, the grants and the records in its own
//! store (`lastdb_node`, `log_sync`) and calls these functions. Relays are untrusted transport:
//! which entries count is decided node-side only. What a caller may deposit, read and delete on
//! a relay is one function, [`admit`], which every relay calls. No clock and no I/O.
//!
//! # Signed bytes
//!
//! See [`encode`] for the exact binary layout. Common header (big-endian):
//! domain UTF-8 + `0x00`, then `database_id`(32) · `node_key`(32) ·
//! `device_id`(32) · `writer_seq`(u64) · `prev_hash`(32) · `authored_at_ms`(u64) ·
//! `lamport`(u64) · `seen_heads` (u16 + hashes sorted ascending).
//!
//! Domains: birth=`lastdb-birth-v1`, data=`lastdb-mutation-v1`,
//! bundle=`lastdb-bundle-v1`, grant=`lastdb-grant-v1`,
//! schema=`lastdb-schema-v1`, blob_delete=`lastdb-blob-delete-v1`,
//! heads=`lastdb-heads-v1`, relays=`lastdb-relays-v1`,
//! snapshot=`lastdb-snapshot-v1`. There is no lease kind: an entry of kind
//! `lease` does not decode and is refused.
//!
//! An entry of a kind this build does not know has one outcome, [`EntryReadError::NewerLastDb`]:
//! see [`read_closed_entry`], which is also how serde decodes a [`SignedEntry`]: only the closed form
//! of an entry is read. Relay protocol 1 reads openly through [`v1`], until it is retired.
//!
//! A `bundle` entry is a wire kind that no node authors. [`evaluate`] answers it as pending on
//! its blob, and a node refuses it.
//!
//! Wire `signature`: base64url, no padding, 86 characters. Hex ids: 64 lowercase.
//! `device_id`: 64 lowercase hex (32 bytes, same as `node_key`). `entry_hash = SHA-256(signed_bytes ‖ signature_raw_64)`.
//!
//! # Who signs what
//!
//! Only the publisher signs entries that count: direct data, bundles and the
//! publisher kinds. A member with a `submit` or `write` grant signs proposals
//! (`stream = proposal`), which change nothing until the publisher signs a
//! direct entry that cites one in `incorporated_from`, or a `heads` entry that
//! records it as not accepted. A member's direct entry is refused.
//! Grants only add: a grantee holds the strongest role among its grants still
//! in force, and a grant ends only when its `until_ms` passes. There is no
//! revoke and no early end.
//!
//! # Record LWW payload
//!
//! See [`payload`]: `u16 record_key_len` + key + `value_bytes` (empty = tombstone).
//! Whole-record LWW by `(lamport, node_key, device_id)`. The order value
//! `lamport` is a time in milliseconds set when the write was made.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

mod accept;
mod admission;
mod auth;
mod author;
mod bundle;
mod encode;
mod entry;
mod grant_book;
mod grant_verify;
mod grants;
mod ids;
mod kinds;
mod named_blobs;
mod open_form;
mod payload;
mod proposal;
mod read;
mod record_key;
mod sealed;
mod snapshot_body;
pub mod v1;
mod wire;

pub use accept::{
    birth_proof_bytes, birth_proof_for, evaluate, position_of, stream_id_of,
    verify_birth_signature, AcceptContext, AcceptOutcome, PendingReason, RejectReason, StreamHead,
    LAMPORT_LIMIT,
};
pub use admission::{admit, Operation, Refused};
pub use author::{
    author_birth, author_bundle, author_data, author_grant, author_heads, author_schema,
    author_snapshot, data_record, data_record_with_file, grant_renewing, grant_until, hash_of,
    sign_entry, AuthorCtx, MAX_AUTHOR_SEEN_HEADS,
};
pub use bundle::{validate_bundle_body, BUNDLE_BLOB_SIZE_MAX, BUNDLE_CHANGE_COUNT_MAX};
pub use encode::signed_bytes;
pub use entry::{
    BirthBody, BlobDeleteBody, BundleBody, DataBody, DeviceHead, EntryHeader, GrantBody, HeadsBody,
    IncorporatedFrom, MutationFileRef, RelayUrl, RelaysBody, SchemaBody, SignedEntry, SnapshotBody,
    SnapshotThrough,
};
pub use grant_book::{
    may_propose, proposal_may_write, BookGrant, GrantBook, GrantTip, NewestGrant, ProposalBase,
    MIN_RENEWAL_PERIOD_MS,
};
pub use grant_verify::{
    verify_birth, verify_named_snapshot, verify_publisher_grant, VerifiedBirth,
};
pub use grants::{AcceptedMeta, GrantState};
pub use ids::{DatabaseId, DeviceId, EntryHash, Hex32, IdError, NodeKey, StreamId};
pub use kinds::{domain, EntryKind, Grantee, Role, StreamKind};
pub use named_blobs::named_blobs;
pub use payload::{
    decode_record_payload, encode_record_payload, PayloadError, RecordPayload, RecordPosition,
};
pub use proposal::{
    AbsentTag, ExpectAbsent, ExpectRevision, IntentExpected, IntentMutation, IntentStamp,
    ProposalChange, ProposalDocument, ProposalIntent, ProposalKey, ProposalKind, StampTag,
};
pub use read::{read_closed_entry, unknown_kind, EntryReadError};
pub use record_key::{join_record_key, split_record_key, RANGE_SEPARATOR};
pub use sealed::{pack_hiding_namespace, unpack_hiding_namespace, SealOpener, SEALED_NAMESPACE};
pub use wire::{
    decode_signature_b64url, encode_signature_b64url, entry_hash, verify_entry_signature,
    EncodeError, VerifyError,
};
