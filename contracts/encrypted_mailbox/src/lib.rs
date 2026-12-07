//! Encrypted mailbox and deliver wire contract. Pure types and checks, no I/O.
//!
//! Address derivation, from the approved design:
//!
//! ```text
//! deliver  = SHA-256("lastdb-deliver-v3"     ‖ 0x00 ‖ publisher_ed25519 ‖ secret)
//! request  = SHA-256("lastdb-invite-req-v1"  ‖ 0x00 ‖ invite_secret)
//! response = SHA-256("lastdb-invite-resp-v1" ‖ 0x00 ‖ invite_secret)
//! ```
//!
//! Keys and secrets are 32 raw bytes. An address does not include a day.
//! An object is canonical header JSON immediately followed by the seal trailer
//! (`ephemeral_x25519_pk(32) ‖ 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)` for
//! [`ObjectKind::Mailbox`], or `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)` for
//! [`ObjectKind::DeliverObject`]). The seal plaintext is canonical JSON of a
//! [`Signed`] invite request, invite join, or deliver body, the associated data
//! is `JCS(header)`, and every object signature binds `JCS(header)` via
//! `DOMAIN ‖ 0x00 ‖ JCS(header) ‖ 0x00 ‖ JCS(unsigned)`.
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
mod x25519;

pub use accept::{
    accept_deliver, accept_invite_join, accept_invite_request, AcceptedDeliver, AcceptedInviteJoin,
    AcceptedInviteRequest, DeliverRead, InviteJoinRead, InviteRequestRead,
};
pub use address::{
    deliver_address, invite_request_address, invite_response_address, ObjectAddress,
};
pub use contact::{
    encode_contact_link, parse_contact_link, NodeContact, CONTACT_DOMAIN, CONTACT_LINK_PREFIX,
};
pub use deliver::{
    parse_deliver_link, DeliverBody, DeliverLink, DELIVER_DOMAIN, DELIVER_LINK_VERSION,
    REVOKED_CONTENT_TYPE,
};
pub use invite::{
    check_grant_end, check_invite_end, invite_possession_proof, voucher_hash, InviteJoin,
    InviteRequest, InviteToken, INVITE_DOMAIN, INVITE_JOIN_DOMAIN, INVITE_PROOF_DOMAIN,
    INVITE_REQUEST_BODY_DOMAIN, VOUCHER_HASH_DOMAIN,
};
pub use millis::Millis;
pub use mutation_log::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey, Role};
pub use object::{
    associated_data, join_object, mailbox_seal_hkdf_info, split_object, ObjectHeader, ObjectKind,
    SealedObject, MAILBOX_SEAL_HKDF_INFO, MAILBOX_SEAL_HKDF_SALT, MIN_DELIVER_CIPHERTEXT_BYTES,
    MIN_MAILBOX_CIPHERTEXT_BYTES, SEAL_ENVELOPE_VERSION, SEAL_NONCE_BYTES, SEAL_TAG_BYTES,
    X25519_PUBLIC_KEY_BYTES,
};
pub use secret::{LinkKey, ReadKey, Secret, Voucher};
pub use signed::{
    node_fingerprint, ObjectBody, Signed, StandaloneBody, StatementBody, SIGNED_VERSION,
};
pub use x25519::require_x25519_key;

/// Domain mixed into a deliver address, without the separator byte.
/// Distinct from the invite address domains, so those addresses cannot collide.
pub const DELIVER_ADDRESS_DOMAIN: &[u8] = b"lastdb-deliver-v3";
/// Domain mixed into an invite request address. No public key.
pub const INVITE_REQUEST_DOMAIN: &[u8] = b"lastdb-invite-req-v1";
/// Domain mixed into an invite response address. No public key.
pub const INVITE_RESPONSE_DOMAIN: &[u8] = b"lastdb-invite-resp-v1";
/// Single `0x00` separator byte between an address domain and the following input.
pub const ADDRESS_SEPARATOR: u8 = 0;
/// Object key prefix for one mailbox object.
pub const MAILBOX_KEY_PREFIX: &str = "m/";
/// Object key prefix for one deliver object.
pub const DELIVER_KEY_PREFIX: &str = "d/";
/// Largest sealed mailbox object, in bytes.
pub const MAX_MAILBOX_OBJECT_BYTES: usize = 64 * 1024;
/// Largest sealed deliver object, in bytes.
pub const MAX_DELIVER_OBJECT_BYTES: usize = 10 * 1024 * 1024;
/// Longest an invite token may run after its `issued_at_ms` (24 hours).
/// The default end is this long. A later `ends_at_ms` is rejected.
/// The grant signed at redemption ends no later than the token.
pub const MAX_INVITE_GRANT_MS: u64 = 24 * 60 * 60 * 1000;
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
