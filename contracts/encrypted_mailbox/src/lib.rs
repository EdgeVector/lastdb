//! Generic encrypted mailbox and deliver envelopes. Pure types and checks, no I/O.
//!
//! Applications own message addresses, signed payloads and invitation policy.
//! The object envelope, signing domains and seal framing remain stable.
//! This crate does not encrypt.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

mod accept;
mod address;
mod app_envelope;
mod contact;
mod deliver;
mod millis;
mod object;
mod secret;
mod signed;
mod x25519;

pub use accept::{accept_deliver, AcceptedDeliver, DeliverRead};
pub use address::{deliver_address, ObjectAddress};
pub use app_envelope::AppEnvelope;
pub use contact::{
    encode_contact_link, parse_contact_link, NodeContact, CONTACT_DOMAIN, CONTACT_LINK_PREFIX,
};
pub use deliver::{
    parse_deliver_link, DeliverBody, DeliverLink, DELIVER_DOMAIN, DELIVER_LINK_VERSION,
    REVOKED_CONTENT_TYPE,
};
pub use millis::Millis;
pub use mutation_log::{DatabaseId, DeviceId, EntryHash, Hex32, NodeKey, Role};
pub use object::{
    associated_data, join_object, mailbox_seal_hkdf_info, split_object, ObjectHeader, ObjectKind,
    SealedObject, MAILBOX_SEAL_HKDF_INFO, MAILBOX_SEAL_HKDF_SALT, MIN_DELIVER_CIPHERTEXT_BYTES,
    MIN_MAILBOX_CIPHERTEXT_BYTES, SEAL_ENVELOPE_VERSION, SEAL_NONCE_BYTES, SEAL_TAG_BYTES,
    X25519_PUBLIC_KEY_BYTES,
};
pub use secret::{voucher_hash, LinkKey, Secret, Voucher, VOUCHER_HASH_DOMAIN};
pub use signed::{
    node_fingerprint, ObjectBody, Signed, StandaloneBody, StatementBody, SIGNED_VERSION,
};
pub use x25519::require_x25519_key;

/// Domain mixed into a deliver address, without the separator byte.
pub const DELIVER_ADDRESS_DOMAIN: &[u8] = b"lastdb-deliver-v3";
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
