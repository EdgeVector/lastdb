//! Object header and the `header ‖ ciphertext` envelope.
//!
//! Wire framing:
//! - [`ObjectKind::DeliverObject`]: `JCS(header) ‖ 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)`
//!   (AES-256-GCM under `link_key` with a fresh 96-bit CSPRNG nonce per upload and
//!   `AAD = JCS(header)`). Minimum ciphertext trailer: 29 bytes.
//! - [`ObjectKind::Mailbox`]:
//!   `JCS(header) ‖ ephemeral_x25519_pk(32) ‖ 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)`
//!   (ephemeral X25519 DH + HKDF-SHA256 with [`MAILBOX_SEAL_HKDF_SALT`] and
//!   [`mailbox_seal_hkdf_info`] into AES-256-GCM with a fresh 96-bit CSPRNG nonce and
//!   `AAD = JCS(header)`). Minimum ciphertext trailer: 61 bytes.

use serde::{Deserialize, Serialize};

use crate::{
    require_x25519_key, ContractError, Hex32, Millis, ObjectAddress, MAX_DELIVER_OBJECT_BYTES,
    MAX_MAILBOX_OBJECT_BYTES, OBJECT_VERSION,
};

/// Leading version byte of the AES-256-GCM seal envelope (`0x01`).
pub const SEAL_ENVELOPE_VERSION: u8 = 1;
/// Length of the fresh CSPRNG AES-256-GCM nonce, in bytes (96 bits).
///
/// Every upload—including every [`ObjectKind::DeliverObject`] update or
/// revocation under a reused [`crate::LinkKey`]—must use a fresh 96-bit
/// CSPRNG nonce.
pub const SEAL_NONCE_BYTES: usize = 12;
/// Length of the AES-256-GCM authentication tag, in bytes (128 bits).
pub const SEAL_TAG_BYTES: usize = 16;
/// Length of the ephemeral X25519 public key prefix on a [`ObjectKind::Mailbox`] seal.
pub const X25519_PUBLIC_KEY_BYTES: usize = 32;
/// Smallest valid ciphertext trailer for [`ObjectKind::DeliverObject`] (29 bytes):
/// `0x01 ‖ nonce(12) ‖ ciphertext(>=0) ‖ tag(16)`.
pub const MIN_DELIVER_CIPHERTEXT_BYTES: usize = 1 + SEAL_NONCE_BYTES + SEAL_TAG_BYTES;
/// Smallest valid ciphertext trailer for [`ObjectKind::Mailbox`] (61 bytes):
/// `ephemeral_x25519_pk(32) ‖ 0x01 ‖ nonce(12) ‖ ciphertext(>=0) ‖ tag(16)`.
pub const MIN_MAILBOX_CIPHERTEXT_BYTES: usize =
    X25519_PUBLIC_KEY_BYTES + MIN_DELIVER_CIPHERTEXT_BYTES;
/// HKDF-SHA256 salt for deriving the AES-256-GCM key of a [`ObjectKind::Mailbox`] seal.
pub const MAILBOX_SEAL_HKDF_SALT: &[u8] = b"lastdb-mailbox-seal-v1";
/// HKDF-SHA256 info prefix for deriving the AES-256-GCM key of a [`ObjectKind::Mailbox`] seal.
pub const MAILBOX_SEAL_HKDF_INFO: &[u8] = b"lastdb-mailbox-seal-aes256gcm-v1";

/// Upper bound on canonical [`ObjectHeader`] JSON bytes scanned by [`split_object`].
const MAX_OBJECT_HEADER_BYTES: usize = 256;

/// `kind` in an object header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    /// An invite request or join, sealed to the other node.
    Mailbox,
    /// A deliver body sealed with the link key.
    #[serde(rename = "deliver")]
    DeliverObject,
}

impl ObjectKind {
    /// Largest sealed object of this kind.
    #[must_use]
    pub const fn max_bytes(self) -> usize {
        match self {
            Self::Mailbox => MAX_MAILBOX_OBJECT_BYTES,
            Self::DeliverObject => MAX_DELIVER_OBJECT_BYTES,
        }
    }

    /// Smallest valid ciphertext trailer for this kind.
    #[must_use]
    pub const fn min_ciphertext_bytes(self) -> usize {
        match self {
            Self::Mailbox => MIN_MAILBOX_CIPHERTEXT_BYTES,
            Self::DeliverObject => MIN_DELIVER_CIPHERTEXT_BYTES,
        }
    }
}

/// Clear header that precedes the seal. Its canonical JSON is both the seal's
/// associated data and part of the signed statement input.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectHeader {
    /// Always [`OBJECT_VERSION`].
    pub version: u16,
    /// Mailbox or deliver.
    pub kind: ObjectKind,
    /// Address the object was written to.
    pub address: ObjectAddress,
    /// When the sender built this object, as a canonical decimal string.
    pub issued_at_ms: Millis,
}

impl ObjectHeader {
    /// Version, non-zero address, and a non-zero issue time.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.version == OBJECT_VERSION && !self.address.is_zero() && self.issued_at_ms.get() != 0
        {
            Ok(())
        } else {
            Err(ContractError::Invalid("object.header"))
        }
    }
}

/// One object split into its header and the untouched seal bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedObject<'a> {
    /// Parsed header.
    pub header: ObjectHeader,
    /// Bytes after the canonical header. The seal trailer, not opened here.
    pub ciphertext: &'a [u8],
}

/// Build the HKDF-SHA256 `info` bytes for a [`ObjectKind::Mailbox`] seal:
/// `MAILBOX_SEAL_HKDF_INFO ‖ 0x00 ‖ ephemeral_x25519_pk(32) ‖ recipient_x25519_pk(32) ‖ address(32)`.
#[must_use]
pub fn mailbox_seal_hkdf_info(
    ephemeral_public: Hex32,
    recipient_public: Hex32,
    address: ObjectAddress,
) -> Vec<u8> {
    let mut info = Vec::with_capacity(MAILBOX_SEAL_HKDF_INFO.len() + 1 + 32 * 3);
    info.extend_from_slice(MAILBOX_SEAL_HKDF_INFO);
    info.push(0);
    info.extend_from_slice(ephemeral_public.as_bytes());
    info.extend_from_slice(recipient_public.as_bytes());
    info.extend_from_slice(address.as_bytes());
    info
}

/// Canonical header JSON. Callers pass this as the seal's associated data.
pub fn associated_data(header: &ObjectHeader) -> Result<Vec<u8>, ContractError> {
    header.check()?;
    canonical_header(header)
}

/// `canonical header ‖ ciphertext`, within the kind's size cap.
pub fn join_object(header: &ObjectHeader, ciphertext: &[u8]) -> Result<Vec<u8>, ContractError> {
    header.check()?;
    check_seal_framing(header.kind, ciphertext)?;
    let header_bytes = canonical_header(header)?;
    let total = header_bytes
        .len()
        .checked_add(ciphertext.len())
        .ok_or(ContractError::Invalid("object.size"))?;
    if total > header.kind.max_bytes() {
        return Err(ContractError::Invalid("object.size"));
    }
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&header_bytes);
    bytes.extend_from_slice(ciphertext);
    Ok(bytes)
}

/// Split an object whose header is exactly canonical JSON.
pub fn split_object(bytes: &[u8]) -> Result<SealedObject<'_>, ContractError> {
    if bytes.len() < MIN_DELIVER_CIPHERTEXT_BYTES || bytes.len() > MAX_DELIVER_OBJECT_BYTES {
        return Err(ContractError::Invalid("object.size"));
    }
    if bytes.first() != Some(&b'{') {
        return Err(ContractError::Invalid("object.header"));
    }
    let header_window = bytes.get(..MAX_OBJECT_HEADER_BYTES).unwrap_or(bytes);
    let mut stream =
        serde_json::Deserializer::from_slice(header_window).into_iter::<ObjectHeader>();
    let Some(Ok(header)) = stream.next() else {
        return Err(ContractError::Invalid("object.header"));
    };
    let end = stream.byte_offset();
    header.check()?;
    if bytes.len() > header.kind.max_bytes() {
        return Err(ContractError::Invalid("object.size"));
    }
    if &bytes[..end] != canonical_header(&header)?.as_slice() {
        return Err(ContractError::Invalid("object.header"));
    }
    let ciphertext = &bytes[end..];
    if ciphertext.len() < header.kind.min_ciphertext_bytes() {
        return Err(ContractError::Invalid("object.size"));
    }
    check_seal_framing(header.kind, ciphertext)?;
    Ok(SealedObject { header, ciphertext })
}

fn check_seal_framing(kind: ObjectKind, ciphertext: &[u8]) -> Result<(), ContractError> {
    if ciphertext.len() < kind.min_ciphertext_bytes() {
        return Err(ContractError::Invalid("object.seal"));
    }
    match kind {
        ObjectKind::DeliverObject => {
            if ciphertext[0] != SEAL_ENVELOPE_VERSION {
                return Err(ContractError::Invalid("object.seal"));
            }
        }
        ObjectKind::Mailbox => {
            let ephemeral: [u8; X25519_PUBLIC_KEY_BYTES] = ciphertext[..X25519_PUBLIC_KEY_BYTES]
                .try_into()
                .map_err(|_| ContractError::Invalid("object.seal"))?;
            require_x25519_key(Hex32::from_bytes(ephemeral))
                .map_err(|_| ContractError::Invalid("object.seal"))?;
            if ciphertext[X25519_PUBLIC_KEY_BYTES] != SEAL_ENVELOPE_VERSION {
                return Err(ContractError::Invalid("object.seal"));
            }
        }
    }
    Ok(())
}

pub(crate) fn require_placed(
    header: &ObjectHeader,
    kind: ObjectKind,
    address: ObjectAddress,
) -> Result<Vec<u8>, ContractError> {
    header.check()?;
    if header.kind == kind && header.address == address {
        canonical_header(header)
    } else {
        Err(ContractError::Invalid("object.header"))
    }
}

pub(crate) fn require_fresh(
    issued_at_ms: u64,
    prior_issued_at_ms: Option<u64>,
) -> Result<(), ContractError> {
    if prior_issued_at_ms.is_some_and(|prior| issued_at_ms <= prior) {
        Err(ContractError::Invalid("object.stale"))
    } else {
        Ok(())
    }
}

fn canonical_header(header: &ObjectHeader) -> Result<Vec<u8>, ContractError> {
    let value = serde_json::to_value(header).map_err(|_| ContractError::Encoding)?;
    app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)
}
