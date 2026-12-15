//! App key rotations (`app.key-rotation`), signed by the old and the new root key, and
//! unrevoked continuity path resolution.

use crate::{
    canonicalize, sign_labeled, valid_app_id, verify_labeled, verifying_key_from_base64, SigningKey,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use lastdb_cloud_api::registry::{
    AppKeyRotationStatement, KeyRotationRecord, APP_KEY_ROTATION_KIND,
};
use lastdb_cloud_api::registry::{
    AppRevocationTargetType, RotateAppKeyRequest, SignedAppRevocation,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

#[path = "rotation_path.rs"]
mod rotation_path;

pub use rotation_path::has_unrevoked_rotation_path;

/// Maximum directed key-rotation chain length accepted for unattended subscriber upgrades.
pub const MAX_KEY_ROTATION_HOPS: usize = 16;

/// Largest key rotation statement a reader decodes (4 KiB).
const MAX_ROTATION_STATEMENT_BYTES: usize = 4096;

/// A verified key rotation: the fields of its statement and the record that carries it.
///
/// It serializes as its [`KeyRotationRecord`] and deserializes only a record that verifies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "KeyRotationRecord", try_from = "KeyRotationRecord")]
pub struct SignedAppKeyRotation {
    /// The app whose root key moved.
    pub app_id: String,
    /// The root key before the rotation.
    pub old_publisher_key: String,
    /// The root key after the rotation.
    pub new_publisher_key: String,
    /// The rotation's place among the app's rotations, from 1.
    pub version: u64,
    /// When the registry recorded the rotation (RFC 3339).
    pub rotated_at: String,
    /// The record as listed, with its statement bytes and both signatures.
    pub record: KeyRotationRecord,
}

impl From<SignedAppKeyRotation> for KeyRotationRecord {
    fn from(rotation: SignedAppKeyRotation) -> Self {
        rotation.record
    }
}

impl TryFrom<KeyRotationRecord> for SignedAppKeyRotation {
    type Error = String;

    fn try_from(record: KeyRotationRecord) -> Result<Self, String> {
        verify_key_rotation(&record)
    }
}

/// Build the statement both root keys sign to move `app_id` to `new_publisher_key`.
#[must_use]
pub fn key_rotation_statement(
    app_id: &str,
    old_publisher_key: &str,
    new_publisher_key: &str,
    version: u64,
) -> AppKeyRotationStatement {
    AppKeyRotationStatement {
        kind: APP_KEY_ROTATION_KIND.to_owned(),
        app_id: app_id.to_owned(),
        old_publisher_key: old_publisher_key.to_owned(),
        new_publisher_key: new_publisher_key.to_owned(),
        version,
    }
}

pub(crate) fn validate_canonical_key(
    key: &str,
    label: &str,
) -> Result<crate::VerifyingKey, String> {
    let vk = verifying_key_from_base64(key).map_err(|e| format!("invalid {label}: {e}"))?;
    if BASE64.encode(vk.as_bytes()) != key {
        return Err(format!("{label} is not canonical base64"));
    }
    Ok(vk)
}

/// Sign a [`RotateAppKeyRequest`] with the current root key and the new root key. `version`
/// is one more than the app's last rotation (1 for the first).
pub fn sign_key_rotation(
    old_root_key: &SigningKey,
    new_root_key: &SigningKey,
    app_id: &str,
    version: u64,
) -> Result<RotateAppKeyRequest, String> {
    if !valid_app_id(app_id) {
        return Err("invalid app_id for key rotation".into());
    }
    if version == 0 {
        return Err("key rotation version starts at 1".into());
    }
    let old_publisher_key = BASE64.encode(old_root_key.verifying_key().as_bytes());
    let new_publisher_key = BASE64.encode(new_root_key.verifying_key().as_bytes());
    if new_publisher_key == old_publisher_key {
        return Err("new publisher key must differ from current publisher key".into());
    }
    let statement = key_rotation_statement(app_id, &old_publisher_key, &new_publisher_key, version);
    let value = serde_json::to_value(&statement).map_err(|e| e.to_string())?;
    let bytes = canonicalize(&value).map_err(|e| e.to_string())?;
    Ok(RotateAppKeyRequest {
        statement: BASE64.encode(&bytes),
        old_sig: sign_labeled(old_root_key, APP_KEY_ROTATION_KIND, &bytes),
        new_sig: sign_labeled(new_root_key, APP_KEY_ROTATION_KIND, &bytes),
    })
}

/// Verify a listed [`KeyRotationRecord`]: both signatures over the exact statement bytes,
/// then the statement read tolerantly.
pub fn verify_key_rotation(record: &KeyRotationRecord) -> Result<SignedAppKeyRotation, String> {
    let bytes = BASE64
        .decode(&record.statement)
        .map_err(|_| "key rotation statement is not base64".to_owned())?;
    if bytes.len() > MAX_ROTATION_STATEMENT_BYTES {
        return Err("key rotation statement exceeds 4 KiB".into());
    }
    let stmt: AppKeyRotationStatement = serde_json::from_slice(&bytes)
        .map_err(|e| format!("key rotation statement does not parse: {e}"))?;
    if stmt.kind != APP_KEY_ROTATION_KIND || !valid_app_id(&stmt.app_id) || stmt.version == 0 {
        return Err("invalid key rotation statement".into());
    }
    let old_vk = validate_canonical_key(&stmt.old_publisher_key, "old_publisher_key")?;
    let new_vk = validate_canonical_key(&stmt.new_publisher_key, "new_publisher_key")?;
    if stmt.old_publisher_key == stmt.new_publisher_key {
        return Err(format!(
            "key rotation for {} cannot target the same key",
            stmt.app_id
        ));
    }
    if !crate::tarball::valid_rfc3339(&record.rotated_at) {
        return Err(format!(
            "key rotation rotated_at timestamp for {} is invalid",
            stmt.app_id
        ));
    }
    verify_labeled(&old_vk, &record.old_sig, APP_KEY_ROTATION_KIND, &bytes)?;
    verify_labeled(&new_vk, &record.new_sig, APP_KEY_ROTATION_KIND, &bytes)?;
    Ok(SignedAppKeyRotation {
        app_id: stmt.app_id,
        old_publisher_key: stmt.old_publisher_key,
        new_publisher_key: stmt.new_publisher_key,
        version: stmt.version,
        rotated_at: record.rotated_at.clone(),
        record: record.clone(),
    })
}

pub(crate) fn self_revoked_keys<'a>(
    app_id: &str,
    revocations: &'a [SignedAppRevocation],
) -> HashSet<&'a str> {
    revocations
        .iter()
        .filter(|rev| {
            rev.statement.app_id == app_id
                && rev.statement.target.target_type == AppRevocationTargetType::PublisherKey
                && rev.statement.target.value == rev.signer_key
        })
        .map(|rev| rev.statement.target.value.as_str())
        .collect()
}

pub(crate) fn has_directed_rotation_path(
    app_id: &str,
    from_key: &str,
    to_key: &str,
    rotations: &[SignedAppKeyRotation],
    blocked_keys: &HashSet<&str>,
) -> bool {
    if from_key == to_key {
        return !blocked_keys.contains(from_key);
    }
    if blocked_keys.contains(from_key) || blocked_keys.contains(to_key) {
        return false;
    }
    let edges = build_rotation_edges(app_id, rotations, blocked_keys);
    let mut visited = HashSet::from([from_key]);
    let mut queue = VecDeque::from([(from_key, 0usize)]);
    while let Some((current, hops)) = queue.pop_front() {
        if hops >= MAX_KEY_ROTATION_HOPS {
            continue;
        }
        let Some(next_keys) = edges.get(current) else {
            continue;
        };
        for &next in next_keys {
            if next == to_key {
                return true;
            }
            if !blocked_keys.contains(next) && visited.insert(next) {
                queue.push_back((next, hops + 1));
            }
        }
    }
    false
}

fn build_rotation_edges<'a>(
    app_id: &str,
    rotations: &'a [SignedAppKeyRotation],
    blocked_keys: &HashSet<&str>,
) -> HashMap<&'a str, Vec<&'a str>> {
    let mut edges: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
    for rot in rotations {
        if rot.app_id == app_id
            && rot.old_publisher_key != rot.new_publisher_key
            && !blocked_keys.contains(rot.old_publisher_key.as_str())
        {
            let list = edges.entry(rot.old_publisher_key.as_str()).or_default();
            let next = rot.new_publisher_key.as_str();
            if !list.contains(&next) {
                list.push(next);
            }
        }
    }
    edges
}

/// Verified key rotations of a list. A rotation that does not verify is skipped; two different
/// rotations of one app with the same version refuse the list.
pub(crate) fn read_rotations(
    records: Vec<lastdb_cloud_api::decode::Readable<KeyRotationRecord>>,
    skipped: &mut usize,
) -> Result<Vec<SignedAppKeyRotation>, String> {
    let mut key_rotations = Vec::with_capacity(records.len());
    let mut rotation_versions: HashMap<(String, u64), SignedAppKeyRotation> = HashMap::new();
    for record in records {
        let record = record
            .into_read()
            .ok_or_else(|| "key rotation does not parse".to_owned());
        let Ok(rotation) = record.and_then(|r| verify_key_rotation(&r)) else {
            *skipped += 1;
            continue;
        };
        let slot = (rotation.app_id.clone(), rotation.version);
        if let Some(seen) = rotation_versions.get(&slot) {
            if seen != &rotation {
                return Err(format!(
                    "registry list has two key rotations of {} with version {}",
                    rotation.app_id, rotation.version
                ));
            }
            continue;
        }
        rotation_versions.insert(slot, rotation.clone());
        key_rotations.push(rotation);
    }
    Ok(key_rotations)
}
