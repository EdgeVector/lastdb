//! Pairing from a QR code the owner's node shows.
//!
//! `lastdb pair qr` draws a one-time X25519 key and a mailbox address, seals
//! this node's identity to that key (the same bundle as `lastdb pair export`),
//! puts it in the mailbox, and shows a QR code that carries the one-time
//! secret. The phone scans it, keeps the secret as its pairing session, and
//! then uses the same poll and commit as a phone-shown code.
//!
//! The QR code is [`portable_formats::pairing::PairOffer`] (`LASTDB:PAIR1/…`, QR
//! alphanumeric mode). It is a secret for as long as it is valid. Treat it like the
//! recovery phrase: it is valid for [`QR_TTL_MS`] and opens once, because the
//! phone deletes the mailbox object when it commits. When the code expires
//! untaken, the CLI deletes the object.
//!
//! The phone side ([`scan`], then `poll` and `commit`) needs no flag: the shipping phone
//! app pairs this way.
//!
//! Pairing is a plain copy of this node's identity. The phone gets the full
//! seed and keeps it with no time limit; nothing deletes the phone's copy.

use std::path::Path;

use encrypted_mailbox::{require_x25519_key, Hex32, ObjectAddress};
use portable_formats::pairing::{PairOffer, FINGERPRINT_BYTES, OFFER_TTL_MS};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use super::bundle::{seal_export, short_fingerprint};
use super::code::{
    address_of, code_error, draw_secret, now_ms, payload_for, random_address, store_session,
    Session,
};
use super::{transfer, INVALID, NOT_IN_MAILBOX};

/// How long a node-shown code can be scanned.
pub const QR_TTL_MS: u64 = OFFER_TTL_MS;

/// What `lastdb pair qr` shows. `qr` is a secret until `expires_at_ms`.
pub struct QrExport {
    pub qr: Zeroizing<String>,
    pub address: String,
    pub fingerprint: String,
    pub expires_at_ms: u64,
}

/// What the phone learned from a scan. `payload` is its own session's code,
/// for `poll` and `commit`. `fingerprint` is the node the QR code names;
/// commit checks the bundle against it.
pub struct Scanned {
    pub payload: String,
    pub fingerprint: String,
}

/// Seal this node's identity for one phone and return the QR code.
///
/// # Errors
///
/// The home has no `identity.key`, or the mailbox refused the object.
pub async fn show_qr(home: &Path) -> Result<QrExport, String> {
    let expires_at_ms = now_ms()?.saturating_add(QR_TTL_MS);
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or_else(|| "home has no identity.key".to_string())?;
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed.as_slice())
        .map_err(|_| "home identity.key is not a node seed".to_string())?;
    let fingerprint = short_fingerprint(&pair.public_key_bytes());
    let (secret, public_key) = draw_secret()?;
    let address = random_address()?;
    let object = seal_export(home, &seed, address, public_key, expires_at_ms)?;
    transfer::put(home, &address, &object).await?;
    let offer = PairOffer {
        secret: *secret,
        address: *address.as_bytes(),
        expires_at_ms,
        fingerprint: fingerprint_bytes(&fingerprint)?,
    };
    Ok(QrExport {
        qr: offer.encode(),
        address: address.hex(),
        fingerprint,
        expires_at_ms,
    })
}

/// Whether the phone has taken the object: it deletes it when it commits.
///
/// # Errors
///
/// The address is not valid or the mailbox did not answer.
pub async fn taken(home: &Path, address: &str) -> Result<bool, String> {
    let address = ObjectAddress::parse(address).map_err(|_| INVALID)?;
    match transfer::fetch(home, &address).await {
        Ok(_) => Ok(false),
        Err(error) if error == NOT_IN_MAILBOX => Ok(true),
        Err(error) => Err(error),
    }
}

/// Delete an untaken object, so an expired code opens nothing.
///
/// # Errors
///
/// The address is not valid or the mailbox did not delete the object.
pub async fn withdraw(home: &Path, address: &str) -> Result<(), String> {
    let address = ObjectAddress::parse(address).map_err(|_| INVALID)?;
    transfer::delete(home, &address).await
}

/// Phone side: keep the scanned secret as this home's pairing session.
///
/// Returns this session's code for `poll` and `commit`. The secret is written
/// only to the private session file that `commit` and `cancel` delete.
///
/// # Errors
///
/// The QR code is not valid, is of a newer version (update the app), or has expired.
pub fn scan(home: &Path, qr: &str) -> Result<Scanned, String> {
    let offer = PairOffer::decode(qr).map_err(code_error)?;
    if now_ms()? >= offer.expires_at_ms {
        return Err("pairing code expired".into());
    }
    let secret = Zeroizing::new(offer.secret);
    let public_key = PublicKey::from(&StaticSecret::from(*secret)).to_bytes();
    require_x25519_key(Hex32::from_bytes(public_key)).map_err(|_| INVALID)?;
    let session = Session {
        secret,
        address: address_of(&offer.address)?,
        expires_at_ms: offer.expires_at_ms,
        public_key,
    };
    store_session(home, &session)?;
    Ok(Scanned {
        payload: payload_for(&session)?,
        fingerprint: offer.fingerprint_hex(),
    })
}

fn fingerprint_bytes(hex: &str) -> Result<[u8; FINGERPRINT_BYTES], String> {
    fold_db::hex::hex_decode_array::<FINGERPRINT_BYTES>(hex)
        .ok_or_else(|| "node fingerprint is not hex".to_string())
}
