//! The QR payload a new device shows. It holds no secrets.

use std::path::Path;

use encrypted_mailbox::{require_x25519_key, Hex32, ObjectAddress};
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

use super::{require_enabled, SESSION_FILE, TTL_MS, VERSION};

#[derive(Serialize, Deserialize)]
struct PairCode {
    v: u32,
    k: String,
    a: String,
    exp: u64,
}

/// The stored session (`disk_format`), with its secret cleared when it leaves memory.
struct SessionFile(disk_format::dto_home::PairingSessionFile);

impl Drop for SessionFile {
    fn drop(&mut self) {
        self.0.secret.zeroize();
    }
}

pub(crate) struct Session {
    pub secret: Zeroizing<[u8; 32]>,
    pub address: ObjectAddress,
    pub exp_ms: u64,
    pub public_key: [u8; 32],
}

pub fn show_code(home: &Path) -> Result<String, String> {
    require_enabled()?;
    let now = now_ms()?;
    if let Some(session) = read_session(home)? {
        if session.exp_ms > now {
            return payload_for(&session);
        }
    }
    let (secret, public_key) = draw_secret()?;
    let session = Session {
        secret,
        address: random_address()?,
        exp_ms: now.saturating_add(TTL_MS),
        public_key,
    };
    store_session(home, &session)?;
    payload_for(&session)
}

pub(crate) fn parse_payload(payload: &str) -> Result<(ObjectAddress, [u8; 32], u64), String> {
    let code: PairCode = serde_json::from_str(payload.trim())
        .map_err(|_| "pairing code is not valid".to_string())?;
    if code.v != VERSION || code.exp == 0 {
        return Err("pairing code is not valid".into());
    }
    let address = ObjectAddress::parse(&code.a).map_err(|_| "pairing code is not valid")?;
    let public_key = lowercase_hex32(&code.k)?;
    require_x25519_key(Hex32::from_bytes(public_key)).map_err(|_| "pairing code is not valid")?;
    Ok((address, public_key, code.exp))
}

pub(crate) fn load_session(home: &Path) -> Result<Session, String> {
    read_session(home)?.ok_or_else(|| "pairing code is not valid".to_string())
}

pub(crate) fn current(home: &Path) -> Result<Option<Session>, String> {
    read_session(home)
}

pub(crate) fn delete_session(home: &Path) -> Result<(), String> {
    crate::profile::private_fs::remove_private(&session_path(home))
        .map_err(|error| format!("cannot delete the pairing session: {error}"))
}

pub(crate) fn now_ms() -> Result<u64, String> {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "system clock is before the unix epoch".to_string())?
        .as_millis();
    u64::try_from(ms).map_err(|_| "system clock is out of range".to_string())
}

pub(crate) fn payload_for(session: &Session) -> Result<String, String> {
    let code = PairCode {
        v: VERSION,
        k: app_identity_crypto::hex_lower(&session.public_key),
        a: session.address.hex(),
        exp: session.exp_ms,
    };
    serde_json::to_string(&code).map_err(|error| format!("pairing code: {error}"))
}

pub(crate) fn store_session(home: &Path, session: &Session) -> Result<(), String> {
    let file = SessionFile(disk_format::dto_home::PairingSessionFile {
        v: VERSION,
        secret: app_identity_crypto::hex_lower(session.secret.as_slice()),
        address: session.address.hex(),
        exp_ms: session.exp_ms,
    });
    let bytes = Zeroizing::new(
        serde_json::to_vec(&file.0).map_err(|error| format!("pairing session: {error}"))?,
    );
    crate::profile::private_fs::write_private(&session_path(home), &bytes)
        .map_err(|error| format!("cannot write the pairing session: {error}"))
}

fn read_session(home: &Path) -> Result<Option<Session>, String> {
    let Some(bytes) = crate::offline_home::read_private_named(
        &session_path(home),
        4096,
        "pairing session must be a private owner file",
        "pairing session exceeds its size limit",
    )
    .map_err(str::to_owned)?
    else {
        return Ok(None);
    };
    let file = SessionFile(
        serde_json::from_slice(&bytes).map_err(|_| "pairing code is not valid".to_string())?,
    );
    let file = &file.0;
    if file.v != VERSION {
        return Err("pairing code is not valid".into());
    }
    let secret = lowercase_hex32(&file.secret)?;
    let public_key = PublicKey::from(&StaticSecret::from(secret)).to_bytes();
    let address = ObjectAddress::parse(&file.address).map_err(|_| "pairing code is not valid")?;
    Ok(Some(Session {
        secret: Zeroizing::new(secret),
        address,
        exp_ms: file.exp_ms,
        public_key,
    }))
}

fn session_path(home: &Path) -> std::path::PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(SESSION_FILE)
}

pub(crate) fn draw_secret() -> Result<(Zeroizing<[u8; 32]>, [u8; 32]), String> {
    for _ in 0..8 {
        let secret = StaticSecret::random_from_rng(OsRng);
        let public_key = PublicKey::from(&secret).to_bytes();
        if require_x25519_key(Hex32::from_bytes(public_key)).is_ok() {
            return Ok((Zeroizing::new(secret.to_bytes()), public_key));
        }
    }
    Err("pairing could not draw a one-time key".into())
}

pub(crate) fn random_address() -> Result<ObjectAddress, String> {
    for _ in 0..4 {
        let mut bytes = [0u8; 32];
        OsRng.fill_bytes(&mut bytes);
        if let Ok(address) = ObjectAddress::parse(&app_identity_crypto::hex_lower(&bytes)) {
            return Ok(address);
        }
    }
    Err("pairing could not draw a mailbox address".into())
}

pub(crate) fn lowercase_hex32(text: &str) -> Result<[u8; 32], String> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err("pairing code is not valid".into());
    }
    fold_db::hex::hex_decode_array(text).ok_or_else(|| "pairing code is not valid".to_string())
}
