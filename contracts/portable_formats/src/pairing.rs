//! The two pairing codes.
//!
//! - **Offer** (`LASTDB:PAIR1/…`): the QR code `lastdb pair qr` shows on the owner's node. It
//!   carries the one-time X25519 secret that opens the sealed bundle, the mailbox address, the
//!   expiry and the node fingerprint. It is a secret until it expires ([`OFFER_TTL_MS`]).
//! - **Join request** (`LASTDB:JOIN1/…`): the code a new device shows. It carries the one-time
//!   X25519 public key, the mailbox address and the expiry ([`REQUEST_TTL_MS`]). It holds no
//!   secret.
//!
//! Only these transfer codes expire. The pairing they make is a plain copy of the node's
//! identity, with no expiry and no wipe (decision-2026-12-15-phone-pairing-no-expiry-no-wipe).
//!
//! ## Text
//!
//! `<stem><version>/<body>`: the stem (`LASTDB:PAIR`, `LASTDB:JOIN`), the decimal version, a
//! slash, and the body in base32 ([`crate::base32`]). Every character is in the QR
//! alphanumeric set. A reader takes the text in either case and compares it in upper case.
//! The version appears only in the prefix.
//!
//! ## Body
//!
//! A list of parameters, each `tag (1 byte) ‖ length (1 byte) ‖ value`, in ascending tag
//! order, each tag at most once. A reader skips a tag it does not know. A known tag with
//! another length, a missing required tag, or tags out of order make the code invalid.
//!
//! | tag | offer | join request | value |
//! |---|---|---|---|
//! | 1 | `secret` | `public_key` | 32 bytes |
//! | 2 | `address` | `address` | 32 bytes: the mailbox address |
//! | 3 | `expires_at_ms` | `expires_at_ms` | 8 bytes, big-endian milliseconds since the epoch |
//! | 4 | `fingerprint` | (none) | 8 bytes: the first 8 bytes of the node fingerprint |

use zeroize::{Zeroize, Zeroizing};

use crate::{base32, TooNew};

/// The stem of the offer, the QR code a node shows.
pub const OFFER_STEM: &str = "LASTDB:PAIR";
/// The offer version this build writes and reads.
pub const OFFER_VERSION: u64 = 1;
/// The stem of the join request, the code a new device shows.
pub const REQUEST_STEM: &str = "LASTDB:JOIN";
/// The join request version this build writes and reads.
pub const REQUEST_VERSION: u64 = 1;

/// How long an offer can be scanned.
pub const OFFER_TTL_MS: u64 = 5 * 60 * 1000;
/// How long a join request can be exported to.
pub const REQUEST_TTL_MS: u64 = 10 * 60 * 1000;

/// Tag of the one-time key: the secret in an offer, the public key in a join request.
pub const TAG_KEY: u8 = 1;
/// Tag of the mailbox address.
pub const TAG_ADDRESS: u8 = 2;
/// Tag of the expiry.
pub const TAG_EXPIRES_AT_MS: u8 = 3;
/// Tag of the node fingerprint (offer only).
pub const TAG_FINGERPRINT: u8 = 4;

/// Bytes of the node fingerprint an offer carries.
pub const FINGERPRINT_BYTES: usize = 8;

/// A code that cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CodeError {
    /// Not a code of this kind, or a broken one.
    #[error("pairing code is not valid")]
    Invalid,
    /// A code of a newer version.
    #[error(transparent)]
    TooNew(TooNew),
}

/// The QR code a node shows. `secret` is cleared when the value leaves memory.
pub struct PairOffer {
    pub secret: [u8; 32],
    pub address: [u8; 32],
    pub expires_at_ms: u64,
    pub fingerprint: [u8; FINGERPRINT_BYTES],
}

impl Drop for PairOffer {
    fn drop(&mut self) {
        self.secret.zeroize();
    }
}

impl PairOffer {
    /// The text of the code. It is a secret until `expires_at_ms`.
    #[must_use]
    pub fn encode(&self) -> Zeroizing<String> {
        let mut body = Zeroizing::new(Vec::with_capacity(88));
        push(&mut body, TAG_KEY, &self.secret);
        push(&mut body, TAG_ADDRESS, &self.address);
        push(
            &mut body,
            TAG_EXPIRES_AT_MS,
            &self.expires_at_ms.to_be_bytes(),
        );
        push(&mut body, TAG_FINGERPRINT, &self.fingerprint);
        Zeroizing::new(format!(
            "{OFFER_STEM}{OFFER_VERSION}/{}",
            base32::encode(&body)
        ))
    }

    /// Read an offer.
    ///
    /// # Errors
    ///
    /// [`CodeError::TooNew`] for a newer version, [`CodeError::Invalid`] otherwise.
    pub fn decode(text: &str) -> Result<Self, CodeError> {
        let body = Zeroizing::new(body(text, OFFER_STEM, OFFER_VERSION, "pairing code")?);
        let mut secret = None;
        let mut address = None;
        let mut expires_at_ms = None;
        let mut fingerprint = None;
        for (tag, value) in parameters(&body)? {
            match tag {
                TAG_KEY => secret = Some(fixed::<32>(value)?),
                TAG_ADDRESS => address = Some(fixed::<32>(value)?),
                TAG_EXPIRES_AT_MS => expires_at_ms = Some(expiry(value)?),
                TAG_FINGERPRINT => fingerprint = Some(fixed::<FINGERPRINT_BYTES>(value)?),
                _ => {}
            }
        }
        let mut secret = secret.ok_or(CodeError::Invalid)?;
        let offer = Self {
            secret,
            address: address.ok_or(CodeError::Invalid)?,
            expires_at_ms: expires_at_ms.ok_or(CodeError::Invalid)?,
            fingerprint: fingerprint.ok_or(CodeError::Invalid)?,
        };
        secret.zeroize();
        Ok(offer)
    }

    /// The fingerprint as the node shows it: 16 lower-case hex digits.
    #[must_use]
    pub fn fingerprint_hex(&self) -> String {
        app_identity_crypto::hex_lower(&self.fingerprint)
    }
}

/// The code a new device shows. It holds no secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinRequest {
    pub public_key: [u8; 32],
    pub address: [u8; 32],
    pub expires_at_ms: u64,
}

impl JoinRequest {
    /// The text of the code.
    #[must_use]
    pub fn encode(&self) -> String {
        let mut body = Vec::with_capacity(78);
        push(&mut body, TAG_KEY, &self.public_key);
        push(&mut body, TAG_ADDRESS, &self.address);
        push(
            &mut body,
            TAG_EXPIRES_AT_MS,
            &self.expires_at_ms.to_be_bytes(),
        );
        format!("{REQUEST_STEM}{REQUEST_VERSION}/{}", base32::encode(&body))
    }

    /// Read a join request.
    ///
    /// # Errors
    ///
    /// [`CodeError::TooNew`] for a newer version, [`CodeError::Invalid`] otherwise.
    pub fn decode(text: &str) -> Result<Self, CodeError> {
        let body = body(text, REQUEST_STEM, REQUEST_VERSION, "pairing code")?;
        let mut public_key = None;
        let mut address = None;
        let mut expires_at_ms = None;
        for (tag, value) in parameters(&body)? {
            match tag {
                TAG_KEY => public_key = Some(fixed::<32>(value)?),
                TAG_ADDRESS => address = Some(fixed::<32>(value)?),
                TAG_EXPIRES_AT_MS => expires_at_ms = Some(expiry(value)?),
                _ => {}
            }
        }
        Ok(Self {
            public_key: public_key.ok_or(CodeError::Invalid)?,
            address: address.ok_or(CodeError::Invalid)?,
            expires_at_ms: expires_at_ms.ok_or(CodeError::Invalid)?,
        })
    }
}

fn push(body: &mut Vec<u8>, tag: u8, value: &[u8]) {
    body.push(tag);
    // Every value this build writes is at most 32 bytes.
    body.push(u8::try_from(value.len()).unwrap_or(u8::MAX));
    body.extend_from_slice(value);
}

/// The body bytes of `text` when it is `<stem><version>/<base32>` of the known version.
fn body(text: &str, stem: &str, known: u64, what: &'static str) -> Result<Vec<u8>, CodeError> {
    let upper = Zeroizing::new(text.trim().to_ascii_uppercase());
    let rest = upper.strip_prefix(stem).ok_or(CodeError::Invalid)?;
    let (digits, encoded) = rest.split_once('/').ok_or(CodeError::Invalid)?;
    if digits.is_empty()
        || digits.len() > 9
        || digits.starts_with('0')
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(CodeError::Invalid);
    }
    let version: u64 = digits.parse().map_err(|_| CodeError::Invalid)?;
    if version > known {
        return Err(CodeError::TooNew(TooNew { what, version }));
    }
    if version != known || encoded.is_empty() {
        return Err(CodeError::Invalid);
    }
    base32::decode(encoded).ok_or(CodeError::Invalid)
}

/// The parameters of a body, in order. Tags ascend strictly.
fn parameters(body: &[u8]) -> Result<Vec<(u8, &[u8])>, CodeError> {
    let mut out = Vec::new();
    let mut rest = body;
    let mut last: Option<u8> = None;
    while let [tag, length, tail @ ..] = rest {
        let length = usize::from(*length);
        if tail.len() < length || last.is_some_and(|previous| previous >= *tag) {
            return Err(CodeError::Invalid);
        }
        let (value, next) = tail.split_at(length);
        out.push((*tag, value));
        last = Some(*tag);
        rest = next;
    }
    if rest.is_empty() {
        Ok(out)
    } else {
        Err(CodeError::Invalid)
    }
}

fn fixed<const N: usize>(value: &[u8]) -> Result<[u8; N], CodeError> {
    value.try_into().map_err(|_| CodeError::Invalid)
}

fn expiry(value: &[u8]) -> Result<u64, CodeError> {
    let ms = u64::from_be_bytes(fixed::<8>(value)?);
    if ms == 0 {
        return Err(CodeError::Invalid);
    }
    Ok(ms)
}
