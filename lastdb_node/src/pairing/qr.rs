//! Pairing from a QR code the owner's node shows.
//!
//! `lastdb pair qr` draws a one-time X25519 key and a mailbox address, seals
//! this node's identity to that key (the same bundle as `lastdb pair export`),
//! puts it in the mailbox, and shows a QR code that carries the one-time
//! secret. The phone scans it, keeps the secret as its pairing session, and
//! then uses the same poll and commit as a phone-shown code.
//!
//! The QR code is a secret for as long as it is valid. Treat it like the
//! recovery phrase: it is valid for [`QR_TTL_MS`] and opens once, because the
//! phone deletes the mailbox object when it commits. When the code expires
//! untaken, the CLI deletes the object.
//!
//! The bundle carries `device_expires_ms`. The phone stores it with the seed,
//! and `Node::open_paired` refuses and wipes the paired home once it passes.
//! There is no revoke: the pairing ends at that time, and the owner shows a
//! new code to pair again.

use std::path::Path;

use encrypted_mailbox::{require_x25519_key, Hex32, ObjectAddress};
use serde::{Deserialize, Serialize};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

use super::bundle::{seal_export, short_fingerprint};
use super::code::{
    draw_secret, lowercase_hex32, now_ms, payload_for, random_address, store_session, Session,
};
use super::{require_enabled, transfer, NOT_IN_MAILBOX};

/// How long a node-shown code can be scanned.
pub const QR_TTL_MS: u64 = 5 * 60 * 1000;

/// The default time a paired phone keeps the identity.
pub const DEFAULT_DEVICE_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// The longest time a paired phone can keep the identity.
pub const MAX_DEVICE_TTL_MS: u64 = 365 * 24 * 60 * 60 * 1000;

const QR_VERSION: u32 = 2;

/// The QR text. `s` is the one-time secret that opens the sealed bundle.
#[derive(Serialize, Deserialize)]
struct NodeQr {
    v: u32,
    s: String,
    a: String,
    exp: u64,
    f: String,
}

impl Drop for NodeQr {
    fn drop(&mut self) {
        self.s.zeroize();
    }
}

/// What `lastdb pair qr` shows. `qr` is a secret until `exp_ms`.
pub struct QrExport {
    pub qr: Zeroizing<String>,
    pub address: String,
    pub fingerprint: String,
    pub exp_ms: u64,
    pub device_expires_ms: u64,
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
/// `device_ttl_ms` is how long the phone keeps the identity, at most
/// [`MAX_DEVICE_TTL_MS`].
///
/// # Errors
///
/// The home has no `identity.key`, the time is out of range, or the mailbox
/// refused the object.
pub async fn show_qr(home: &Path, device_ttl_ms: u64) -> Result<QrExport, String> {
    if device_ttl_ms == 0 || device_ttl_ms > MAX_DEVICE_TTL_MS {
        return Err("a paired phone can keep the identity for 1 minute to 365 days".into());
    }
    let now = now_ms()?;
    let exp_ms = now.saturating_add(QR_TTL_MS);
    let device_expires_ms = now.saturating_add(device_ttl_ms);
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or_else(|| "home has no identity.key".to_string())?;
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed.as_slice())
        .map_err(|_| "home identity.key is not a node seed".to_string())?;
    let fingerprint = short_fingerprint(&pair.public_key_bytes());
    let (secret, public_key) = draw_secret()?;
    let address = random_address()?;
    let object = seal_export(
        home,
        &seed,
        address,
        public_key,
        exp_ms,
        Some(device_expires_ms),
    )?;
    transfer::put(home, &address, &object).await?;
    let code = NodeQr {
        v: QR_VERSION,
        s: app_identity_crypto::hex_lower(secret.as_slice()),
        a: address.hex(),
        exp: exp_ms,
        f: fingerprint.clone(),
    };
    let qr = Zeroizing::new(
        serde_json::to_string(&code).map_err(|error| format!("pairing code: {error}"))?,
    );
    Ok(QrExport {
        qr,
        address: address.hex(),
        fingerprint,
        exp_ms,
        device_expires_ms,
    })
}

/// Whether the phone has taken the object: it deletes it when it commits.
///
/// # Errors
///
/// The address is not valid or the mailbox did not answer.
pub async fn taken(home: &Path, address: &str) -> Result<bool, String> {
    let address = ObjectAddress::parse(address).map_err(|_| "pairing code is not valid")?;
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
    let address = ObjectAddress::parse(address).map_err(|_| "pairing code is not valid")?;
    transfer::delete(home, &address).await
}

/// Phone side: keep the scanned secret as this home's pairing session.
///
/// Returns this session's code for `poll` and `commit`. The secret is written
/// only to the private session file that `commit` and `cancel` delete.
///
/// # Errors
///
/// Pairing is off, the QR code is not valid or has expired.
pub fn scan(home: &Path, qr: &str) -> Result<Scanned, String> {
    require_enabled()?;
    let code: NodeQr =
        serde_json::from_str(qr.trim()).map_err(|_| "pairing code is not valid".to_string())?;
    if code.v != QR_VERSION || code.exp == 0 || !is_fingerprint(&code.f) {
        return Err("pairing code is not valid".into());
    }
    if now_ms()? >= code.exp {
        return Err("pairing code expired".into());
    }
    let secret = Zeroizing::new(lowercase_hex32(&code.s)?);
    let public_key = PublicKey::from(&StaticSecret::from(*secret)).to_bytes();
    require_x25519_key(Hex32::from_bytes(public_key)).map_err(|_| "pairing code is not valid")?;
    let address = ObjectAddress::parse(&code.a).map_err(|_| "pairing code is not valid")?;
    let session = Session {
        secret,
        address,
        exp_ms: code.exp,
        public_key,
    };
    store_session(home, &session)?;
    Ok(Scanned {
        payload: payload_for(&session)?,
        fingerprint: code.f.clone(),
    })
}

/// Delete a paired home whose time is over.
///
/// Only a directory that holds a LastDB device id is deleted, so a wrong path
/// from the host deletes nothing. The host deletes the seed it stored.
///
/// # Errors
///
/// The home could not be deleted.
pub fn wipe_ended(home: &Path) -> Result<(), String> {
    let marker = home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(disk_format::layout::DEVICE_ID_FILE);
    if !marker.is_file() {
        return Ok(());
    }
    std::fs::remove_dir_all(home)
        .map_err(|error| format!("cannot delete the ended pairing: {error}"))
}

/// Parse `30d`, `12h`, `90m`, or a bare number of days.
///
/// # Errors
///
/// The text is not one of those forms or is out of range.
pub fn parse_device_ttl(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let (digits, unit_ms) = match text.chars().last() {
        Some('d') => (&text[..text.len() - 1], 24 * 60 * 60 * 1000),
        Some('h') => (&text[..text.len() - 1], 60 * 60 * 1000),
        Some('m') => (&text[..text.len() - 1], 60 * 1000),
        _ => (text, 24 * 60 * 60 * 1000),
    };
    let count: u64 = digits
        .parse()
        .map_err(|_| format!("`{text}` is not a time such as 30d, 12h, or 90m"))?;
    let ms = count.saturating_mul(unit_ms);
    if ms == 0 || ms > MAX_DEVICE_TTL_MS {
        return Err("a paired phone can keep the identity for 1 minute to 365 days".into());
    }
    Ok(ms)
}

fn is_fingerprint(text: &str) -> bool {
    text.len() == 16
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}
