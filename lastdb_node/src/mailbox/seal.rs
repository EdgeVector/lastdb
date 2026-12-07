//! Seal and open one mailbox or deliver object.
//!
//! Mailbox plaintext is sealed to the receiver: ephemeral X25519, HKDF-SHA256
//! with the contract salt and info, then AES-256-GCM. The trailer is
//! `ephemeral_x25519_pk ‖ 0x01 ‖ nonce ‖ ciphertext ‖ tag`. A deliver object
//! is the same AES-256-GCM envelope under the link key. Associated data is
//! the canonical object header.

use std::ops::Deref;

use encrypted_mailbox::{
    associated_data, join_object, mailbox_seal_hkdf_info, require_x25519_key, split_object, Hex32,
    LinkKey, ObjectAddress, ObjectHeader, ObjectKind, MAILBOX_SEAL_HKDF_SALT,
    X25519_PUBLIC_KEY_BYTES,
};
use hkdf::Hkdf;
use rand::rngs::OsRng;
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use super::{contract_err, ensure_enabled, MailboxError};

/// Seal `plaintext` to `recipient_public` and join it to `header`.
pub fn seal_mailbox(
    header: &ObjectHeader,
    plaintext: &[u8],
    recipient_public: &[u8; 32],
) -> Result<Vec<u8>, MailboxError> {
    ensure_enabled()?;
    require_kind(header, ObjectKind::Mailbox)?;
    let recipient = Hex32::from_bytes(*recipient_public);
    require_x25519_key(recipient).map_err(contract_err)?;
    let aad = associated_data(header).map_err(contract_err)?;
    let ephemeral = StaticSecret::random_from_rng(OsRng);
    let ephemeral_public = PublicKey::from(&ephemeral);
    let shared = ephemeral.diffie_hellman(&PublicKey::from(*recipient_public));
    if !shared.was_contributory() {
        return Err(MailboxError::Seal);
    }
    let shared_bytes = Zeroizing::new(shared.to_bytes());
    let key = mailbox_aes_key(
        shared_bytes.deref(),
        ephemeral_public.to_bytes(),
        recipient,
        header.address,
    )?;
    let envelope =
        fold_db::crypto::envelope::encrypt_envelope_with_aad(key.deref(), &aad, plaintext)
            .map_err(|_| MailboxError::Seal)?;
    let mut trailer = Vec::with_capacity(X25519_PUBLIC_KEY_BYTES + envelope.len());
    trailer.extend_from_slice(ephemeral_public.as_bytes());
    trailer.extend_from_slice(&envelope);
    join_object(header, &trailer).map_err(contract_err)
}

/// Open a mailbox object with the receiver's X25519 secret.
pub fn open_mailbox(
    object: &[u8],
    recipient_secret: &[u8; 32],
) -> Result<Zeroizing<Vec<u8>>, MailboxError> {
    ensure_enabled()?;
    let sealed = split_object(object).map_err(contract_err)?;
    require_kind(&sealed.header, ObjectKind::Mailbox)?;
    let ephemeral = ephemeral_public(sealed.ciphertext)?;
    require_x25519_key(Hex32::from_bytes(ephemeral)).map_err(contract_err)?;
    let secret = StaticSecret::from(*recipient_secret);
    let shared = secret.diffie_hellman(&PublicKey::from(ephemeral));
    if !shared.was_contributory() {
        return Err(MailboxError::Seal);
    }
    let shared_bytes = Zeroizing::new(shared.to_bytes());
    let recipient = Hex32::from_bytes(PublicKey::from(&secret).to_bytes());
    let key = mailbox_aes_key(
        shared_bytes.deref(),
        ephemeral,
        recipient,
        sealed.header.address,
    )?;
    let aad = associated_data(&sealed.header).map_err(contract_err)?;
    let envelope = &sealed.ciphertext[X25519_PUBLIC_KEY_BYTES..];
    fold_db::crypto::envelope::decrypt_envelope_with_aad(key.deref(), &aad, envelope)
        .map(Zeroizing::new)
        .map_err(|_| MailboxError::Seal)
}

/// Seal `plaintext` under `link_key` and join it to a deliver header.
pub fn seal_deliver(
    header: &ObjectHeader,
    plaintext: &[u8],
    link_key: &LinkKey,
) -> Result<Vec<u8>, MailboxError> {
    ensure_enabled()?;
    require_kind(header, ObjectKind::DeliverObject)?;
    link_key.check().map_err(contract_err)?;
    let aad = associated_data(header).map_err(contract_err)?;
    let envelope =
        fold_db::crypto::envelope::encrypt_envelope_with_aad(link_key.as_bytes(), &aad, plaintext)
            .map_err(|_| MailboxError::Seal)?;
    join_object(header, &envelope).map_err(contract_err)
}

/// Open a deliver object with its link key.
pub fn open_deliver(object: &[u8], link_key: &LinkKey) -> Result<Vec<u8>, MailboxError> {
    ensure_enabled()?;
    link_key.check().map_err(contract_err)?;
    let sealed = split_object(object).map_err(contract_err)?;
    require_kind(&sealed.header, ObjectKind::DeliverObject)?;
    let aad = associated_data(&sealed.header).map_err(contract_err)?;
    fold_db::crypto::envelope::decrypt_envelope_with_aad(
        link_key.as_bytes(),
        &aad,
        sealed.ciphertext,
    )
    .map_err(|_| MailboxError::Seal)
}

fn require_kind(header: &ObjectHeader, kind: ObjectKind) -> Result<(), MailboxError> {
    if header.kind == kind {
        Ok(())
    } else {
        Err(MailboxError::Contract("object.kind"))
    }
}

fn ephemeral_public(ciphertext: &[u8]) -> Result<[u8; 32], MailboxError> {
    let bytes = ciphertext
        .get(..X25519_PUBLIC_KEY_BYTES)
        .ok_or(MailboxError::Seal)?;
    bytes.try_into().map_err(|_| MailboxError::Seal)
}

fn mailbox_aes_key(
    shared: &[u8],
    ephemeral: [u8; 32],
    recipient: Hex32,
    address: ObjectAddress,
) -> Result<Zeroizing<[u8; 32]>, MailboxError> {
    let info = mailbox_seal_hkdf_info(Hex32::from_bytes(ephemeral), recipient, address);
    let mut key = Zeroizing::new([0u8; 32]);
    let okm: &mut [u8] = key.as_mut();
    Hkdf::<Sha256>::new(Some(MAILBOX_SEAL_HKDF_SALT), shared)
        .expand(&info, okm)
        .map_err(|_| MailboxError::Seal)?;
    Ok(key)
}
