//! The sealed identity: [`portable_formats::pairing_bundle::PairingBundle`] in one mailbox
//! object. The seed is not logged and the bundle has no `Debug`.
//!
//! The bundle carries its own database rows, not this home's registry file. The sender writes
//! the rows from its registry; the receiver writes its registry from the rows in its own home
//! format.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use disk_format::dto_home::{DatabaseRegistryFile, RegistryEntryFile, RegistryReadKeyFile};
use encrypted_mailbox::{
    AppEnvelope, Millis, NodeKey, ObjectAddress, ObjectHeader, ObjectKind, OBJECT_VERSION,
};
use fold_db::security::Ed25519KeyPair;
use portable_formats::pairing_bundle::{
    BundleError, PairingBundle, PairingDatabase, PairingReadKey, BUNDLE_VERSION,
};
use zeroize::Zeroizing;

use super::code::{lowercase_hex32, now_ms};
use super::{map_mailbox, INVALID, NAMESPACE, SIZE_ERROR};

/// An opened bundle, checked against the code that asked for it.
pub(crate) struct Bundle(PairingBundle);

impl Bundle {
    pub(crate) fn name(&self) -> &str {
        &self.0.name
    }

    pub(crate) fn fingerprint(&self) -> &str {
        &self.0.fingerprint
    }

    pub(crate) fn account(&self) -> &str {
        &self.0.account
    }

    pub(crate) fn owner(&self) -> &str {
        &self.0.owner
    }

    pub(crate) fn database_count(&self) -> usize {
        self.0.databases.len()
    }

    pub(crate) fn database_names(&self) -> Vec<String> {
        self.0
            .databases
            .iter()
            .filter_map(|row| row.name.clone())
            .filter(|name| !name.is_empty())
            .collect()
    }

    /// The registry this home writes, in this build's registry format.
    pub(crate) fn registry(&self) -> DatabaseRegistryFile {
        registry_of(&self.0)
    }

    pub(crate) fn seed_bytes(&self) -> Result<Zeroizing<[u8; 32]>, String> {
        let bytes = Zeroizing::new(lowercase_hex32(&self.0.seed)?);
        let pair = Ed25519KeyPair::from_secret_key(bytes.as_slice())
            .map_err(|_| "pairing bundle does not match its node key".to_string())?;
        if app_identity_crypto::hex_lower(&pair.public_key_bytes()) != self.0.owner {
            return Err("pairing bundle does not match its node key".into());
        }
        Ok(bytes)
    }
}

/// Seal this node's identity for the code `address` / `recipient`, which expires at
/// `expires_at_ms`.
pub(crate) fn seal_export(
    home: &Path,
    seed: &[u8; 32],
    address: ObjectAddress,
    recipient: [u8; 32],
    expires_at_ms: u64,
) -> Result<Vec<u8>, String> {
    let pair = Ed25519KeyPair::from_secret_key(seed)
        .map_err(|_| "home identity.key is not a node seed".to_string())?;
    let owner = app_identity_crypto::hex_lower(&pair.public_key_bytes());
    let registry = crate::host::owned::wire_for_pairing(home, seed)?;
    let databases = rows_of(&registry);
    let name = default_name(&registry.default_id, &databases)?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    let bundle = PairingBundle {
        version: BUNDLE_VERSION,
        session: address.hex(),
        recipient: app_identity_crypto::hex_lower(&recipient),
        expires_at_ms,
        name,
        fingerprint: short_fingerprint(&pair.public_key_bytes()),
        account,
        owner,
        seed: app_identity_crypto::hex_lower(seed),
        default_database: registry.default_id.clone(),
        databases,
    };
    // The header states when the object was issued; the expiry is the code's, in the bundle.
    let header = ObjectHeader {
        version: OBJECT_VERSION,
        kind: ObjectKind::Mailbox,
        address,
        issued_at_ms: Millis::from_u64(now_ms()?),
    };
    seal_bundle(&header, &bundle, &recipient)
}

pub(crate) fn open_sealed(
    object: &[u8],
    secret: &[u8; 32],
    address: ObjectAddress,
    recipient: [u8; 32],
    expires_at_ms: u64,
) -> Result<Bundle, String> {
    if now_ms()? >= expires_at_ms {
        return Err("pairing code expired".into());
    }
    let header = encrypted_mailbox::split_object(object)
        .map_err(|_| INVALID.to_string())?
        .header;
    if header.kind != ObjectKind::Mailbox || header.address != address {
        return Err(INVALID.into());
    }
    let plain = crate::mailbox::open_mailbox(object, secret).map_err(map_mailbox)?;
    let wrapped: AppEnvelope = serde_json::from_slice(&plain).map_err(|_| INVALID.to_string())?;
    if wrapped.app != NAMESPACE {
        return Err(INVALID.into());
    }
    let bytes = Zeroizing::new(
        STANDARD
            .decode(&wrapped.plaintext)
            .map_err(|_| INVALID.to_string())?,
    );
    let bundle = PairingBundle::from_json(&bytes).map_err(|error| match error {
        BundleError::TooNew(too_new) => too_new.to_string(),
        BundleError::Invalid => INVALID.to_string(),
    })?;
    let bundle = Bundle(bundle);
    check_bound(&bundle, address, recipient, expires_at_ms)?;
    Ok(bundle)
}

pub(crate) fn short_fingerprint(public_key: &[u8; 32]) -> String {
    let hex = encrypted_mailbox::node_fingerprint(&NodeKey::from_bytes(*public_key)).to_hex();
    hex.get(..16).unwrap_or(&hex).to_owned()
}

fn rows_of(registry: &DatabaseRegistryFile) -> Vec<PairingDatabase> {
    registry
        .databases
        .iter()
        .map(|row| PairingDatabase {
            id: row.id.clone(),
            name: row.name.clone(),
            read_key: match &row.read_key {
                RegistryReadKeyFile::Derived => PairingReadKey::Derived,
                RegistryReadKeyFile::Given { key, owner, link } => PairingReadKey::Given {
                    key: key.clone(),
                    owner: owner.clone(),
                    link: link.clone(),
                },
            },
            relay: row.relay.clone(),
        })
        .collect()
}

fn registry_of(bundle: &PairingBundle) -> DatabaseRegistryFile {
    DatabaseRegistryFile {
        format: disk_format::versions::REGISTRY_FORMAT,
        default_id: bundle.default_database.clone(),
        databases: bundle
            .databases
            .iter()
            .filter_map(|row| {
                let read_key = match &row.read_key {
                    PairingReadKey::Derived => RegistryReadKeyFile::Derived,
                    PairingReadKey::Given { key, owner, link } => RegistryReadKeyFile::Given {
                        key: key.clone(),
                        owner: owner.clone(),
                        link: link.clone(),
                    },
                    // `PairingBundle::from_json` refuses a bundle with an unknown source.
                    PairingReadKey::Unknown => return None,
                };
                Some(RegistryEntryFile {
                    id: row.id.clone(),
                    name: row.name.clone(),
                    read_key,
                    relay: row.relay.clone(),
                })
            })
            .collect(),
    }
}

fn seal_bundle(
    header: &ObjectHeader,
    bundle: &PairingBundle,
    recipient: &[u8; 32],
) -> Result<Vec<u8>, String> {
    let inner = Zeroizing::new(
        serde_json::to_vec(bundle).map_err(|error| format!("pairing bundle: {error}"))?,
    );
    let envelope = AppEnvelope {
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
    expires_at_ms: u64,
) -> Result<(), String> {
    let wire = &bundle.0;
    if wire.session != address.hex()
        || wire.expires_at_ms != expires_at_ms
        || wire.recipient != app_identity_crypto::hex_lower(&recipient)
    {
        return Err(INVALID.into());
    }
    let seed = bundle.seed_bytes()?;
    let pair = Ed25519KeyPair::from_secret_key(seed.as_slice())
        .map_err(|_| "pairing bundle does not match its node key".to_string())?;
    if short_fingerprint(&pair.public_key_bytes()) != wire.fingerprint {
        return Err(INVALID.into());
    }
    if default_name(&wire.default_database, &wire.databases)? != wire.name {
        return Err("pairing bundle name does not match its registry".into());
    }
    crate::host::owned::validate_pairing_registry(&seed, &bundle.registry())?;
    let account = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    if account != wire.account {
        return Err(INVALID.into());
    }
    Ok(())
}

fn default_name(default_id: &str, rows: &[PairingDatabase]) -> Result<String, String> {
    rows.iter()
        .find(|row| row.id == default_id)
        .and_then(|row| row.name.clone())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "pairing bundle name does not match its registry".to_string())
}
