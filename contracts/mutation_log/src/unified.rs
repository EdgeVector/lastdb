//! The Unified signing rule and the Unified id rule.
//!
//! ```text
//! frame   = format(1) ‖ signer(32) ‖ signature(64) ‖ label ‖ 0x00 ‖ bytes
//! message = format ‖ label ‖ 0x00 ‖ bytes            signature = Ed25519(signer, message)
//! ```
//!
//! `format` is the first byte of every frame. [`FRAME_FORMAT`] `0x01` is Ed25519 signatures,
//! SHA-256 ids and this layout; it is the only format this build reads and writes. The signature
//! covers the format byte, so a frame cannot be moved to another format. A frame of another
//! format is not understood ([`FrameError::UnknownFormat`]): this build cannot check its
//! signature or read its header, so it applies nothing of it. A relay refuses it on deposit; a
//! node that reads one from a relay stops its stream there, as for a frame that needs a newer
//! level, and asks again on its next turn (a build that knows the format reads on).
//!
//! A signed thing exists only as its frame. [`verify_labelled`] checks the signature over the
//! bytes as received and then reads the label. Nothing here rebuilds bytes from parsed fields.
//! The signature check is strict Ed25519 (`app_identity_crypto::verify`), and a weak signer key
//! is refused, as for every entry before the unified protocol.
//!
//! Ids: a thing that exists as bytes is `SHA-256(exact bytes)`, so an entry id is
//! `SHA-256(frame)` ([`entry_id`]). A database id is
//! `SHA-256("id.database" ‖ 0x00 ‖ owner key(32) ‖ salt(32))` ([`database_id`]). There is no
//! database key and no creation proof: the id names the owner and the salt, and the owner
//! signs the creation.

use app_identity_crypto::{SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::ids::{DatabaseId, EntryId, Hex32, NodeKey};
use crate::labels::{is_label, label, LABEL_MAX};

/// The format byte of the frames this build reads and writes: Ed25519 + SHA-256 + the layout of
/// this crate.
pub const FRAME_FORMAT: u8 = 0x01;

/// The longest frame a reader accepts (1 MiB). This includes older signed frames in
/// local logs, backups and relay segments. Never truncate or re-sign an existing frame.
pub const MAX_FRAME_BYTES: usize = 1024 * 1024;

/// The longest frame this build signs, including the header, label and signature.
/// A 256 KiB frame takes 349,526 bytes in unpadded base64url, leaving room for the
/// relay's keys and metadata in a 400 KiB inline item. Larger files travel as blobs.
pub const MAX_AUTHORED_FRAME_BYTES: usize = 256 * 1024;

/// The format byte of `frame`: its first byte. `None` for no bytes.
#[must_use]
pub fn frame_format(frame: &[u8]) -> Option<u8> {
    frame.first().copied()
}

/// Why bytes are not a frame, or a frame was not made.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// The first byte is a frame format this build does not know. The frame is not damage: a
    /// newer LastDB may write it. A holder applies nothing of it.
    #[error("the frame format 0x{0:02x} is not one this LastDB understands")]
    UnknownFormat(u8),
    /// The frame exceeds the signing or reading limit.
    #[error("frame too long (signing limit {MAX_AUTHORED_FRAME_BYTES} bytes, reading limit {MAX_FRAME_BYTES} bytes)")]
    TooLong,
    /// Fewer bytes than a format byte, a signer, a signature and a label.
    #[error("a frame is shorter than its format byte, signer, signature and label")]
    Short,
    /// The signer is not an Ed25519 public key.
    #[error("the signer of a frame is not a valid Ed25519 public key")]
    BadSigner,
    /// The signer is a small-order Ed25519 point.
    #[error("the signer of a frame is a weak Ed25519 point")]
    WeakSigner,
    /// The signature does not verify over the bytes as received.
    #[error("the signature of a frame does not verify")]
    BadSignature,
    /// The signed bytes do not start with a label and `0x00`.
    #[error("a frame does not start with a label")]
    BadLabel,
    /// The signing key is not the signer the header names.
    #[error("the signing key is not the signer of the frame")]
    SignerMismatch,
    /// The bytes after the label do not have the layout of the label.
    #[error("a `{label}` frame is malformed: {what}")]
    Malformed {
        /// The label of the frame.
        label: String,
        /// What is wrong.
        what: &'static str,
    },
}

/// A frame whose signature verified: the signer, the label, and the bytes after the label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Labelled<'a> {
    /// The Ed25519 public key that signed.
    pub signer: NodeKey,
    /// The raw signature, as received.
    pub signature: &'a [u8; 64],
    /// The label.
    pub label: &'a str,
    /// The bytes after the label and its `0x00`.
    pub bytes: &'a [u8],
}

/// Sign `bytes` under `label`: the one signing function of the unified protocol. Returns the
/// frame `format(1) ‖ signer(32) ‖ signature(64) ‖ label ‖ 0x00 ‖ bytes`, with the signature
/// over `format ‖ label ‖ 0x00 ‖ bytes`.
///
/// # Errors
///
/// [`FrameError::BadLabel`] when `label` is not a label, and [`FrameError::TooLong`] when the
/// frame would be longer than [`MAX_AUTHORED_FRAME_BYTES`].
pub fn sign_labelled(
    signing_key: &SigningKey,
    label: &str,
    bytes: &[u8],
) -> Result<Vec<u8>, FrameError> {
    if !is_label(label.as_bytes()) {
        return Err(FrameError::BadLabel);
    }
    if HEAD_BYTES + label.len() + 1 + bytes.len() > MAX_AUTHORED_FRAME_BYTES {
        return Err(FrameError::TooLong);
    }
    let mut message = Vec::with_capacity(1 + label.len() + 1 + bytes.len());
    message.push(FRAME_FORMAT);
    message.extend_from_slice(label.as_bytes());
    message.push(0);
    message.extend_from_slice(bytes);
    let signature = app_identity_crypto::sign(signing_key, &message);
    let mut frame = Vec::with_capacity(HEAD_BYTES + message.len() - 1);
    frame.push(FRAME_FORMAT);
    frame.extend_from_slice(&signing_key.verifying_key().to_bytes());
    frame.extend_from_slice(&signature);
    frame.extend_from_slice(&message[1..]);
    Ok(frame)
}

/// The bytes before the label: the format byte, the signer and the signature.
pub(crate) const HEAD_BYTES: usize = 1 + 32 + 64;

/// Verify a frame over its bytes as received, then read its label.
///
/// # Errors
///
/// A [`FrameError`] when the format byte is not [`FRAME_FORMAT`], the frame is short or longer
/// than [`MAX_FRAME_BYTES`], the signer is not a usable key, the signature does not verify, or
/// the signed bytes do not start with a label.
pub fn verify_labelled(frame: &[u8]) -> Result<Labelled<'_>, FrameError> {
    let (format, rest) = frame.split_first().ok_or(FrameError::Short)?;
    if *format != FRAME_FORMAT {
        return Err(FrameError::UnknownFormat(*format));
    }
    if frame.len() > MAX_FRAME_BYTES {
        return Err(FrameError::TooLong);
    }
    let (signer, rest) = rest.split_first_chunk::<32>().ok_or(FrameError::Short)?;
    let (signature, signed) = rest.split_first_chunk::<64>().ok_or(FrameError::Short)?;
    let key = VerifyingKey::from_bytes(signer).map_err(|_| FrameError::BadSigner)?;
    if key.is_weak() {
        return Err(FrameError::WeakSigner);
    }
    let mut message = Vec::with_capacity(1 + signed.len());
    message.push(*format);
    message.extend_from_slice(signed);
    app_identity_crypto::verify(&key, signature, &message).map_err(|_| FrameError::BadSignature)?;
    let end = signed
        .iter()
        .take(LABEL_MAX + 1)
        .position(|byte| *byte == 0)
        .ok_or(FrameError::BadLabel)?;
    let (name, after) = signed.split_at(end);
    let (_, bytes) = after.split_first().ok_or(FrameError::BadLabel)?;
    if !is_label(name) {
        return Err(FrameError::BadLabel);
    }
    Ok(Labelled {
        signer: NodeKey::from_bytes(*signer),
        signature,
        label: std::str::from_utf8(name).map_err(|_| FrameError::BadLabel)?,
        bytes,
    })
}

/// The id of an entry: `SHA-256(frame)`, over the exact bytes of the frame.
#[must_use]
pub fn entry_id(frame: &[u8]) -> EntryId {
    Hex32::from_bytes(Sha256::digest(frame).into())
}

/// The id of a database: `SHA-256("id.database" ‖ 0x00 ‖ owner key(32) ‖ salt(32))`.
#[must_use]
pub fn database_id(owner: &NodeKey, salt: &Hex32) -> DatabaseId {
    let mut hasher = Sha256::new();
    hasher.update(label::ID_DATABASE.as_bytes());
    hasher.update([0u8]);
    hasher.update(owner.as_bytes());
    hasher.update(salt.as_bytes());
    Hex32::from_bytes(hasher.finalize().into())
}
