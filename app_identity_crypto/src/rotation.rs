//! Root-signed app key-rotation verification and unrevoked continuity path resolution.

use crate::{
    canonicalize, sign, valid_app_id, verify, verifying_key_from_base64, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use exemem_cloud_api::registry::{
    AppKeyRotationStatement, SignedAppKeyRotation, APP_KEY_ROTATION_KIND,
};
use exemem_cloud_api::registry::{
    AppRevocationTargetType, RotateAppKeyRequest, SignedAppRevocation,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};

/// Maximum directed key-rotation chain length accepted for unattended subscriber upgrades.
pub const MAX_KEY_ROTATION_HOPS: usize = 16;

/// Build the canonical JSON statement signed by `old_publisher_key` for a v1 key rotation.
#[must_use]
pub fn key_rotation_statement(
    app_id: &str,
    old_publisher_key: &str,
    new_publisher_key: &str,
) -> Value {
    json!({
        "kind": APP_KEY_ROTATION_KIND,
        "app_id": app_id,
        "old_publisher_key": old_publisher_key,
        "new_publisher_key": new_publisher_key,
    })
}

fn validate_canonical_key(key: &str, label: &str) -> Result<crate::VerifyingKey, String> {
    let vk = verifying_key_from_base64(key).map_err(|e| format!("invalid {label}: {e}"))?;
    if BASE64.encode(vk.as_bytes()) != key {
        return Err(format!("{label} is not canonical base64"));
    }
    Ok(vk)
}

/// Sign a [`RotateAppKeyRequest`] under the current root `old_root_key` handing off to `new_publisher_key`.
pub fn sign_key_rotation(
    old_root_key: &SigningKey,
    app_id: &str,
    new_publisher_key: &str,
) -> Result<RotateAppKeyRequest, String> {
    if !valid_app_id(app_id) {
        return Err("invalid app_id for key rotation".into());
    }
    validate_canonical_key(new_publisher_key, "new_publisher_key")?;
    let old_publisher_key = BASE64.encode(old_root_key.verifying_key().as_bytes());
    if new_publisher_key == old_publisher_key {
        return Err("new publisher key must differ from current publisher key".into());
    }
    let statement = key_rotation_statement(app_id, &old_publisher_key, new_publisher_key);
    let bytes = canonicalize(&statement).map_err(|e| e.to_string())?;
    let sig = sign(old_root_key, &bytes);
    Ok(RotateAppKeyRequest {
        kind: APP_KEY_ROTATION_KIND.to_owned(),
        old_publisher_key,
        new_publisher_key: new_publisher_key.to_owned(),
        old_sig: BASE64.encode(sig),
    })
}

/// Verify a [`SignedAppKeyRotation`] link from `list_version: 2` against `old_publisher_key`
/// over RFC 8785 JCS(`statement`), supporting both `v1` and legacy 2-field statements.
pub fn verify_key_rotation(rotation: &SignedAppKeyRotation) -> Result<(), String> {
    if !valid_app_id(&rotation.app_id) {
        return Err("invalid app_id in key rotation".into());
    }
    let old_vk = validate_canonical_key(&rotation.old_publisher_key, "old_publisher_key")?;
    validate_canonical_key(&rotation.new_publisher_key, "new_publisher_key")?;
    if rotation.old_publisher_key == rotation.new_publisher_key {
        return Err(format!(
            "key rotation for {} cannot target the same key",
            rotation.app_id
        ));
    }
    if rotation.rotated_at.trim().is_empty() || rotation.rotated_at.len() > 64 {
        return Err(format!(
            "key rotation rotated_at timestamp for {} is invalid",
            rotation.app_id
        ));
    }
    let stmt = &rotation.statement;
    if stmt.app_id != rotation.app_id || stmt.new_publisher_key != rotation.new_publisher_key {
        return Err(format!(
            "key rotation statement does not match rotation metadata for {}",
            rotation.app_id
        ));
    }
    match (stmt.kind.as_deref(), stmt.old_publisher_key.as_deref()) {
        (Some(kind), Some(old_key)) => {
            if kind != APP_KEY_ROTATION_KIND || old_key != rotation.old_publisher_key {
                return Err(format!(
                    "key rotation statement does not match v1 rotation metadata for {}",
                    rotation.app_id
                ));
            }
        }
        (None, None) => {}
        _ => {
            return Err(format!(
                "key rotation statement has partial v1 fields for {}",
                rotation.app_id
            ));
        }
    }
    let raw_sig = BASE64
        .decode(&rotation.old_sig)
        .map_err(|e| format!("key rotation signature is not valid base64: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw_sig
        .try_into()
        .map_err(|_| "key rotation signature must be 64 bytes".to_owned())?;
    let value = serde_json::to_value(stmt).map_err(|e| e.to_string())?;
    let bytes = canonicalize(&value).map_err(|e| e.to_string())?;
    verify(&old_vk, &sig, &bytes).map_err(|_| {
        format!(
            "key rotation signature does not verify for {}",
            rotation.app_id
        )
    })
}

/// Return whether a valid, loop-free directed rotation path (up to [`MAX_KEY_ROTATION_HOPS`])
/// connects `from_key` to `to_key` for `app_id` without traversing any revoked `old_publisher_key`.
#[must_use]
pub fn has_unrevoked_rotation_path(
    app_id: &str,
    from_key: &str,
    to_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    if from_key == to_key {
        return true;
    }
    let revoked_keys: HashSet<&str> = revocations
        .iter()
        .filter(|rev| {
            rev.statement.app_id == app_id
                && rev.statement.target.target_type == AppRevocationTargetType::PublisherKey
        })
        .map(|rev| rev.statement.target.value.as_str())
        .collect();
    if revoked_keys.contains(from_key) {
        return false;
    }
    let mut edges: HashMap<&str, Vec<&str>> = HashMap::new();
    for rot in rotations {
        if rot.app_id == app_id
            && rot.old_publisher_key != rot.new_publisher_key
            && !revoked_keys.contains(rot.old_publisher_key.as_str())
        {
            edges
                .entry(rot.old_publisher_key.as_str())
                .or_default()
                .push(rot.new_publisher_key.as_str());
        }
    }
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
            if !revoked_keys.contains(next) && visited.insert(next) {
                queue.push_back((next, hops + 1));
            }
        }
    }
    false
}
