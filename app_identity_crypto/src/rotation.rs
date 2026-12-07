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
    let mut edges: HashMap<&str, Vec<&str>> = HashMap::new();
    for rot in rotations {
        if rot.app_id == app_id
            && rot.old_publisher_key != rot.new_publisher_key
            && !blocked_keys.contains(rot.old_publisher_key.as_str())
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
            if !blocked_keys.contains(next) && visited.insert(next) {
                queue.push_back((next, hops + 1));
            }
        }
    }
    false
}

pub(crate) fn signer_authorized_for_publisher(
    app_id: &str,
    entry_publisher_key: &str,
    signer_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    if signer_key == entry_publisher_key {
        return true;
    }
    let self_revoked = self_revoked_keys(app_id, revocations);
    has_directed_rotation_path(
        app_id,
        entry_publisher_key,
        signer_key,
        rotations,
        &self_revoked,
    )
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
    let self_revoked = self_revoked_keys(app_id, revocations);
    let mut revoked_keys = self_revoked.clone();
    for rev in revocations {
        if rev.statement.app_id == app_id
            && rev.statement.target.target_type == AppRevocationTargetType::PublisherKey
            && (rev.signer_key == rev.statement.target.value
                || has_directed_rotation_path(
                    app_id,
                    &rev.statement.target.value,
                    &rev.signer_key,
                    rotations,
                    &self_revoked,
                ))
        {
            revoked_keys.insert(rev.statement.target.value.as_str());
        }
    }
    has_directed_rotation_path(app_id, from_key, to_key, rotations, &revoked_keys)
}

pub(crate) struct RawListDoc {
    pub list_version: u32,
    pub channel: String,
    pub api_version: u32,
    pub generated_at: String,
    pub expires_at: Option<String>,
    pub environment: Option<String>,
    pub seq: u64,
    pub apps: Vec<Value>,
    pub releases: Vec<Value>,
    pub tarballs: serde_json::Map<String, Value>,
    pub revocations: Vec<Value>,
    pub key_rotations: Vec<SignedAppKeyRotation>,
}

pub(crate) fn parse_raw_list_doc(bytes: &[u8]) -> Result<RawListDoc, String> {
    let invalid = |msg: &str| format!("invalid registry list: {msg}");
    let root: Value = serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()))?;
    let obj = root
        .as_object()
        .ok_or_else(|| invalid("expected JSON object"))?;
    let parse_u32 = |key: &str| -> Result<u32, String> {
        let n = obj
            .get(key)
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid(key))?;
        u32::try_from(n).map_err(|_| invalid(key))
    };
    let parse_opt_str = |key: &str| -> Result<Option<String>, String> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(invalid(key)),
        }
    };
    let parse_opt_array = |key: &str| -> Result<Vec<Value>, String> {
        match obj.get(key) {
            None => Ok(Vec::new()),
            Some(Value::Array(arr)) => Ok(arr.clone()),
            Some(_) => Err(invalid(key)),
        }
    };
    let tarballs = match obj.get("tarballs") {
        None => serde_json::Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => return Err(invalid("tarballs")),
    };
    let raw_rotations = parse_opt_array("key_rotations")?;
    let mut key_rotations = Vec::with_capacity(raw_rotations.len());
    for rot_val in raw_rotations {
        key_rotations.push(
            serde_json::from_value::<SignedAppKeyRotation>(rot_val)
                .map_err(|e| invalid(&e.to_string()))?,
        );
    }
    Ok(RawListDoc {
        list_version: parse_u32("list_version")?,
        channel: obj
            .get("channel")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("channel"))?
            .to_owned(),
        api_version: parse_u32("api_version")?,
        generated_at: obj
            .get("generated_at")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("generated_at"))?
            .to_owned(),
        expires_at: parse_opt_str("expires_at")?,
        environment: parse_opt_str("environment")?,
        seq: obj
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("seq"))?,
        apps: obj
            .get("apps")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("apps"))?
            .clone(),
        releases: parse_opt_array("releases")?,
        tarballs,
        revocations: parse_opt_array("revocations")?,
        key_rotations,
    })
}
