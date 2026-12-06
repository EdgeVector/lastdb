//! Encrypted mailbox and deliver wire contract. Pure types and checks, no I/O.
//!
//! Address derivation, from the approved design:
//!
//! ```text
//! mailbox  = SHA-256("lastdb-mailbox-v3"     ‖ 0x00 ‖ receiver_ed25519 ‖ secret)
//! deliver  = SHA-256("lastdb-deliver-v3"     ‖ 0x00 ‖ publisher_ed25519 ‖ secret)
//! request  = SHA-256("lastdb-invite-req-v1"  ‖ 0x00 ‖ invite_secret)
//! response = SHA-256("lastdb-invite-resp-v1" ‖ 0x00 ‖ invite_secret)
//! ```
//!
//! Keys and secrets are 32 raw bytes. An address does not include a day.
//! An object is canonical header JSON immediately followed by the existing seal.
//! The seal plaintext is canonical JSON of a [`Signed`] invite request, invite
//! join, or deliver body, and the associated data is the canonical header.
//! This crate does not encrypt.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

mod accept;
mod address;
mod contact;
mod deliver;
mod invite;
mod millis;
mod object;
mod secret;
mod signed;

pub use accept::{
    accept_deliver, accept_invite_join, accept_invite_request, AcceptedDeliver, AcceptedInviteJoin,
    AcceptedInviteRequest, DeliverRead, InviteJoinRead, InviteRequestRead,
};
pub use address::{
    deliver_address, invite_request_address, invite_response_address, mailbox_address,
    ObjectAddress,
};
pub use contact::{encode_contact_link, parse_contact_link, NodeContact, CONTACT_LINK_PREFIX};
pub use deliver::{
    parse_deliver_link, DeliverBody, DeliverLink, DELIVER_LINK_VERSION, REVOKED_CONTENT_TYPE,
};
pub use invite::{
    check_grant_end, check_invite_end, invite_possession_proof, voucher_hash, InviteJoin,
    InviteRequest, InviteToken, INVITE_DOMAIN, INVITE_JOIN_DOMAIN, INVITE_PROOF_DOMAIN,
    INVITE_REQUEST_BODY_DOMAIN, VOUCHER_HASH_DOMAIN,
};
pub use millis::Millis;
pub use mutation_log::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey, Role};
pub use object::{
    associated_data, join_object, split_object, ObjectHeader, ObjectKind, SealedObject,
};
pub use secret::{LinkKey, ReadKey, Secret, Voucher};
pub use signed::{node_fingerprint, Signed, StatementBody, SIGNED_VERSION};

/// Domain mixed into a mailbox address, without the separator byte.
pub const MAILBOX_ADDRESS_DOMAIN: &[u8] = b"lastdb-mailbox-v3";
/// Domain mixed into a deliver address, without the separator byte.
/// Distinct from [`MAILBOX_ADDRESS_DOMAIN`], so the two addresses cannot collide.
pub const DELIVER_ADDRESS_DOMAIN: &[u8] = b"lastdb-deliver-v3";
/// Domain mixed into an invite request address. No public key.
pub const INVITE_REQUEST_DOMAIN: &[u8] = b"lastdb-invite-req-v1";
/// Domain mixed into an invite response address. No public key.
pub const INVITE_RESPONSE_DOMAIN: &[u8] = b"lastdb-invite-resp-v1";
/// Single `0x00` byte between an address domain and the public key.
pub const ADDRESS_SEPARATOR: u8 = 0;
/// R2 key prefix for one mailbox object.
pub const MAILBOX_KEY_PREFIX: &str = "m/";
/// R2 key prefix for one deliver object.
pub const DELIVER_KEY_PREFIX: &str = "d/";
/// Largest sealed mailbox object, in bytes.
pub const MAX_MAILBOX_OBJECT_BYTES: usize = 64 * 1024;
/// Largest sealed deliver object, in bytes.
pub const MAX_DELIVER_OBJECT_BYTES: usize = 10 * 1024 * 1024;
/// Longest a mailbox note may remain live after the object's `issued_at_ms`.
/// A longer `expires_at_ms` is rejected.
pub const MAX_NOTE_LIFETIME_MS: u64 = 24 * 60 * 60 * 1000;
/// Longest an invite token may run after its `issued_at_ms`.
/// The default end is this long. A later `ends_at_ms` is rejected.
/// The grant signed at redemption ends no later than the token.
pub const MAX_INVITE_GRANT_MS: u64 = MAX_NOTE_LIFETIME_MS;
/// An unclaimed contact link is dropped after this long.
/// There is no longer setting. A link still unclaimed past this is expired.
pub const UNCLAIMED_SECRET_MS: u64 = MAX_NOTE_LIFETIME_MS;
/// Object header `version`.
pub const OBJECT_VERSION: u16 = 1;
/// Header `kind` for a mailbox object.
pub const MAILBOX_KIND: &str = "mailbox";
/// Header `kind` for a deliver object.
pub const DELIVER_KIND: &str = "deliver";

/// A contract refusal. Callers map it to their own error type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContractError {
    /// A field or invariant is malformed. The string is a stable field name.
    #[error("invalid contract field: {0}")]
    Invalid(&'static str),
    /// The signature, signer key, or signature spelling does not verify.
    #[error("untrusted or invalid signature")]
    Signature,
    /// Canonical JSON encoding failed.
    #[error("cannot encode contract value")]
    Encoding,
}

/// Whether an unclaimed secret created at `created_at_ms` is past its 24 hours.
#[must_use]
pub fn unclaimed_secret_expired(created_at_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(created_at_ms) >= UNCLAIMED_SECRET_MS
}
