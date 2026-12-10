//! The sealed identity. The seed field is not logged and has no `Debug`.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use disk_format::dto_home::{DatabaseRegistryFile, RegistryReadKeyFile};
use encrypted_mailbox::{Millis, NodeKey, ObjectAddress, ObjectHeader, ObjectKind, OBJECT_VERSION};
use fold_db::security::Ed25519KeyPair;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use super::code::now_ms;
use super::{map_mailbox, NAMESPACE, SIZE_ERROR, VERSION};

#[derive(Serialize, Deserialize)]
struct Wrapped {
    app: String,
    plaintext: String,
}

impl Drop for Wrapped {
    fn drop(&mut self) {
        self.plaintext.zeroize();
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Bundle {
    v: u32,
    session: String,
    exp_ms: u64,
    recipient: String,
    name: String,
    fingerprint: String,
    account: String,
    node_key: String,
    seed: String,
    databases: DatabaseRegistryFile,
    /// When the paired device must stop using this identity, in Unix ms.
    /// Set by `lastdb pair qr`. A bundle from `lastdb pair export` has none.
    /// Old readers ignore the field; old bundles read as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    device_expires_ms: Option<u64>,
}

impl Drop for Bundle {
    fn drop(&mut self) {
        self.seed.zeroize();
        for row in &mut self.databases.databases {
            if let RegistryReadKeyFile::Given { key, link, .. } = &mut row.read_key {
                key.zeroize();
                link.zeroize();
            }
        }
    }
}

impl Bundle {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub(crate) fn account(&self) -> &str {
        &self.account
    }

    pub(crate) fn node_key(&self) -> &str {
        &self.node_key
    }

    pub(crate) fn device_expires_ms(&self) -> Option<u64> {
        self.device_expires_ms
    }

    pub(crate) fn database_count(&self) -> usize {
        self.databases.databases.len()
    }

    pub(crate) fn database_names(&self) -> Vec<String> {
        self.databases
            .databases
            .iter()
            .filter_map(|row| row.name.clone())
            .filter(|name| !name.is_empty())
            .collect()
    }

    pub(crate) fn into_registry(self) -> DatabaseRegistryFile {
        self.databases.clone()
    }

    pub(crate) fn seed_bytes(&self) -> Result<Zeroizing<[u8; 32]>, String> {
        let bytes = lowercase_hex32(&self.seed)?;
        let pair = Ed25519KeyPair::from_secret_key(bytes.as_slice())
            .map_err(|_| "pairing bundle does not match its node key".to_string())?;
        if app_identity_crypto::hex_lower(&pair.public_key_bytes()) != self.node_key {
            return Err("pairing bundle does not match its node key".into());
        }
        Ok(Zeroizing::new(bytes))
    }
}

pub(crate) fn seal_export(
    home: &Path,
    seed: &[u8; 32],
    address: ObjectAddress,
    recipient: [u8; 32],
    exp_ms: u64,
    device_expires_ms: Option<u64>,
) -> Result<Vec<u8>, String> {
    let pair = Ed25519KeyPair::from_secret_key(seed)
        .map_err(|_| "home identity.key is not a node seed".to_string())?;
    let node_key = app_identity_crypto::hex_lower(&pair.public_key_bytes());
    let registry = crate::host::owned::wire_for_pairing(home, seed)?;
    let name = default_name(&registry)?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    let bundle = Bundle {
        v: VERSION,
        session: address.hex(),
        exp_ms,
        recipient: app_identity_crypto::hex_lower(&recipient),
        name,
        fingerprint: short_fingerprint(&pair.public_key_bytes()),
        account,
        node_key,
        seed: app_identity_crypto::hex_lower(seed),
        databases: registry,
        device_expires_ms,
    };
    let header = ObjectHeader {
        version: OBJECT_VERSION,
        kind: ObjectKind::Mailbox,
        address,
        issued_at_ms: Millis::from_u64(exp_ms),
    };
    seal_bundle(&header, &bundle, &recipient)
}

pub(crate) fn open_sealed(
    object: &[u8],
    secret: &[u8; 32],
    address: ObjectAddress,
    recipient: [u8; 32],
    exp_ms: u64,
) -> Result<Bundle, String> {
    if now_ms()? >= exp_ms {
        return Err("pairing code expired".into());
    }
    let header = encrypted_mailbox::split_object(object)
        .map_err(|_| "pairing code is not valid".to_string())?
        .header;
    if header.kind != ObjectKind::Mailbox
        || header.address != address
        || header.issued_at_ms.get() != exp_ms
    {
        return Err("pairing code is not valid".into());
    }
    let plain = crate::mailbox::open_mailbox(object, secret).map_err(map_mailbox)?;
    let wrapped: Wrapped =
        serde_json::from_slice(&plain).map_err(|_| "pairing code is not valid".to_string())?;
    if wrapped.app != NAMESPACE {
        return Err("pairing code is not valid".into());
    }
    let bytes = Zeroizing::new(
        STANDARD
            .decode(&wrapped.plaintext)
            .map_err(|_| "pairing code is not valid".to_string())?,
    );
    let bundle: Bundle =
        serde_json::from_slice(&bytes).map_err(|_| "pairing code is not valid".to_string())?;
    check_bound(&bundle, address, recipient, exp_ms)?;
    Ok(bundle)
}

pub(crate) fn short_fingerprint(public_key: &[u8; 32]) -> String {
    let hex = encrypted_mailbox::node_fingerprint(&NodeKey::from_bytes(*public_key)).to_hex();
    hex.get(..16).unwrap_or(&hex).to_owned()
}

fn seal_bundle(
    header: &ObjectHeader,
    bundle: &Bundle,
    recipient: &[u8; 32],
) -> Result<Vec<u8>, String> {
    let inner = Zeroizing::new(
        serde_json::to_vec(bundle).map_err(|error| format!("pairing bundle: {error}"))?,
    );
    let envelope = Wrapped {
        app: NAMESPACE.to_owned(),
        plaintext: STANDARD.encode(inner.as_slice()),
    };
    let wrapped = Zeroizing::new(
        serde_json::to_vec(&envelope).map_err(|error| format!("pairing bundle: {error}"))?,
    );
    if wrapped.len() > encrypted_mailbox::MAX_MAILBOX_OBJECT_BYTES {
        return Err(SIZE_ERROR.into());
    }
    let object = crate::mailbox::seal_mailbox(header, &wrapped, recipient).map_err(map_size)?;
    if object.len() > encrypted_mailbox::MAX_MAILBOX_OBJECT_BYTES {
        return Err(SIZE_ERROR.into());
    }
    Ok(object)
}

fn map_size(error: crate::mailbox::MailboxError) -> String {
    match error {
        crate::mailbox::MailboxError::SizeExceeded
        | crate::mailbox::MailboxError::Contract("object.size") => SIZE_ERROR.into(),
        other => map_mailbox(other),
    }
}

fn check_bound(
    bundle: &Bundle,
    address: ObjectAddress,
    recipient: [u8; 32],
    exp_ms: u64,
) -> Result<(), String> {
    let recipient_hex = app_identity_crypto::hex_lower(&recipient);
    if bundle.v != VERSION
        || bundle.session != address.hex()
        || bundle.exp_ms != exp_ms
        || bundle.recipient != recipient_hex
    {
        return Err("pairing code is not valid".into());
    }
    let seed = bundle.seed_bytes()?;
    let pair = Ed25519KeyPair::from_secret_key(seed.as_slice())
        .map_err(|_| "pairing bundle does not match its node key".to_string())?;
    if short_fingerprint(&pair.public_key_bytes()) != bundle.fingerprint {
        return Err("pairing code is not valid".into());
    }
    if bundle
        .device_expires_ms
        .is_some_and(|expires| expires <= bundle.exp_ms)
    {
        return Err("pairing bundle expires before its code".into());
    }
    if default_name(&bundle.databases)? != bundle.name {
        return Err("pairing bundle name does not match its registry".into());
    }
    crate::host::owned::validate_pairing_registry(&seed, &bundle.databases)?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    if account != bundle.account {
        return Err("pairing code is not valid".into());
    }
    Ok(())
}

fn default_name(registry: &DatabaseRegistryFile) -> Result<String, String> {
    registry
        .databases
        .iter()
        .find(|row| row.id == registry.default_id)
        .and_then(|row| row.name.clone())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "pairing bundle name does not match its registry".to_string())
}

fn lowercase_hex32(text: &str) -> Result<[u8; 32], String> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err("pairing code is not valid".into());
    }
    fold_db::hex::hex_decode_array(text).ok_or_else(|| "pairing code is not valid".to_string())
}
