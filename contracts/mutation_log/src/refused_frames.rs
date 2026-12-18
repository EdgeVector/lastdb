//! Frames a relay and a node must refuse, for the probes and proofs that send them.
//!
//! A probe that proves a refusal needs a frame no author function makes. It is made here,
//! beside the layout, so no probe holds an offset of a frame. Nothing of the product calls
//! these functions.

use app_identity_crypto::SigningKey;

use crate::entry::SignedEntry;
use crate::unified::{sign_labelled, verify_labelled, FrameError};

/// The bytes before the signature of a frame: the format byte and the signer.
const SIGNER_BYTES: usize = 1 + 32;
/// The bytes of the signature of a frame.
const SIGNATURE_BYTES: usize = 64;
/// The bytes after the role of a grant body: `until_ms(8) ‖ renew_until_ms(8)`.
const GRANT_TIMES_BYTES: usize = 16;

/// `frame` with one bit of its signature changed: its signature does not verify.
#[must_use]
pub fn with_changed_signature(frame: &[u8]) -> Vec<u8> {
    let mut changed = frame.to_vec();
    if let Some(byte) = changed.get_mut(SIGNER_BYTES) {
        *byte ^= 1;
    }
    changed
}

/// `frame` with every byte of its signature replaced by `fill`: a signature nobody made.
#[must_use]
pub fn with_made_up_signature(frame: &[u8], fill: u8) -> Vec<u8> {
    let mut forged = frame.to_vec();
    if let Some(signature) = forged.get_mut(SIGNER_BYTES..SIGNER_BYTES + SIGNATURE_BYTES) {
        signature.fill(fill);
    }
    forged
}

/// The signed bytes of `entry` after `edit`, signed again by `key` under the same label. The
/// signature verifies; the body is one no author function writes.
fn signed_again(
    key: &SigningKey,
    entry: &SignedEntry,
    edit: impl FnOnce(&mut Vec<u8>),
) -> Result<Vec<u8>, FrameError> {
    let read = verify_labelled(entry.frame())?;
    let mut bytes = read.bytes.to_vec();
    edit(&mut bytes);
    sign_labelled(key, read.label, &bytes)
}

/// The grant `entry` signed again by `key` with `role` in the place of its role byte. With a
/// byte that is no role, the frame verifies and is no grant.
///
/// # Errors
///
/// As [`verify_labelled`] and [`sign_labelled`]; [`FrameError::BadLabel`] when `entry` is no
/// grant.
pub fn grant_with_role_byte(
    key: &SigningKey,
    entry: &SignedEntry,
    role: u8,
) -> Result<Vec<u8>, FrameError> {
    if !matches!(entry, SignedEntry::Grant { .. }) {
        return Err(FrameError::BadLabel);
    }
    signed_again(key, entry, |signed| {
        if let Some(byte) = signed
            .len()
            .checked_sub(GRANT_TIMES_BYTES + 1)
            .and_then(|at| signed.get_mut(at))
        {
            *byte = role;
        }
    })
}

/// The grant `entry` signed again by `key` without its two times: a grant with no end.
///
/// # Errors
///
/// As [`grant_with_role_byte`].
pub fn grant_without_times(key: &SigningKey, entry: &SignedEntry) -> Result<Vec<u8>, FrameError> {
    if !matches!(entry, SignedEntry::Grant { .. }) {
        return Err(FrameError::BadLabel);
    }
    signed_again(key, entry, |signed| {
        signed.truncate(signed.len().saturating_sub(GRANT_TIMES_BYTES));
    })
}

/// The signed bytes of `entry` signed again by `key` under `label`, a label that is no kind of
/// entry this build knows: what a newer LastDB may sign. The frame verifies and reads as an
/// entry that is not understood.
///
/// # Errors
///
/// As [`verify_labelled`] and [`sign_labelled`].
pub fn under_label(
    key: &SigningKey,
    entry: &SignedEntry,
    label: &str,
) -> Result<Vec<u8>, FrameError> {
    let read = verify_labelled(entry.frame())?;
    sign_labelled(key, label, read.bytes)
}

/// `frame` with its format byte replaced by `format`: a frame of a format this build does not
/// know. It reads as [`FrameError::UnknownFormat`].
#[must_use]
pub fn with_format(frame: &[u8], format: u8) -> Vec<u8> {
    let mut changed = frame.to_vec();
    if let Some(byte) = changed.first_mut() {
        *byte = format;
    }
    changed
}
