//! Root-signed app key-rotation verification and unrevoked continuity path resolution.

use crate::{
    canonicalize, sign, valid_app_id, verify, verifying_key_from_base64, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use lastdb_cloud_api::registry::{
    AppKeyRotationStatement, SignedAppKeyRotation, APP_KEY_ROTATION_KIND,
};
use lastdb_cloud_api::registry::{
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
    if !crate::tarball::valid_rfc3339(&rotation.rotated_at) {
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

fn authorized_key_revokers<'a>(
    app_id: &str,
    rotations: &'a [SignedAppKeyRotation],
    revocations: &'a [SignedAppRevocation],
    self_revoked: &HashSet<&'a str>,
) -> HashMap<&'a str, Vec<&'a str>> {
    let edges = build_rotation_edges(app_id, rotations, self_revoked);
    let mut revokers: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
    for rev in revocations {
        if rev.statement.app_id != app_id
            || rev.statement.target.target_type != AppRevocationTargetType::PublisherKey
        {
            continue;
        }
        let target = rev.statement.target.value.as_str();
        let signer = rev.signer_key.as_str();
        if signer == target
            || has_directed_rotation_path(app_id, target, signer, rotations, self_revoked)
        {
            let list = revokers.entry(target).or_default();
            if !list.contains(&signer) {
                list.push(signer);
            }
        }
    }
    loop {
        let snapshot = revokers.clone();
        let search = RevokerSearch {
            app_id,
            edges: &edges,
            rotations,
            self_revoked,
            revokers: &snapshot,
        };
        let mut changed = false;
        for (target, signers) in &mut revokers {
            let before = signers.len();
            signers.retain(|&signer| signer == *target || search.has_unbroken_path(target, signer));
            changed |= signers.len() != before;
        }
        revokers.retain(|_, signers| !signers.is_empty());
        if !changed {
            break;
        }
    }
    revokers
}

struct RevokerSearch<'a> {
    app_id: &'a str,
    edges: &'a HashMap<&'a str, Vec<&'a str>>,
    rotations: &'a [SignedAppKeyRotation],
    self_revoked: &'a HashSet<&'a str>,
    revokers: &'a HashMap<&'a str, Vec<&'a str>>,
}

impl RevokerSearch<'_> {
    fn has_unbroken_path(&self, target: &str, signer: &str) -> bool {
        if self.self_revoked.contains(target) || self.self_revoked.contains(signer) {
            return false;
        }
        let mut queue: VecDeque<Vec<&str>> = VecDeque::from([vec![target]]);
        let mut expansions = 0usize;
        while let Some(path) = queue.pop_front() {
            if path.len() > MAX_KEY_ROTATION_HOPS || expansions >= 1024 {
                continue;
            }
            expansions += 1;
            let Some(next_keys) = path.last().and_then(|cur| self.edges.get(cur)) else {
                continue;
            };
            for &next in next_keys {
                if path.contains(&next) {
                    continue;
                }
                let mut next_path = Vec::with_capacity(path.len() + 1);
                next_path.extend_from_slice(&path);
                next_path.push(next);
                if next == signer {
                    let intermediates_ok = (1..next_path.len() - 1).all(|idx| {
                        let mid = next_path[idx];
                        let suffix = &next_path[idx + 1..];
                        self.revokers.get(mid).is_none_or(|mid_revokers| {
                            mid_revokers.iter().all(|s| {
                                suffix.contains(s)
                                    || has_directed_rotation_path(
                                        self.app_id,
                                        signer,
                                        s,
                                        self.rotations,
                                        self.self_revoked,
                                    )
                            })
                        })
                    });
                    if intermediates_ok {
                        return true;
                    }
                    continue;
                }
                if !self.self_revoked.contains(next) {
                    queue.push_back(next_path);
                }
            }
        }
        false
    }
}

pub(crate) fn signer_authorized_for_publisher(
    app_id: &str,
    entry_publisher_key: &str,
    signer_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    has_unrevoked_rotation_path(
        app_id,
        entry_publisher_key,
        signer_key,
        rotations,
        revocations,
    )
}

/// Return whether a valid, loop-free directed rotation path (up to [`MAX_KEY_ROTATION_HOPS`])
/// connects `from_key` to `to_key` for `app_id`, allowing successor revocations signed along
/// (or downstream of) the path to `to_key` while rejecting self-revoked keys, revoked `to_key`,
/// and forked branches whose key was revoked by a divergent descendant.
#[must_use]
pub fn has_unrevoked_rotation_path(
    app_id: &str,
    from_key: &str,
    to_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    let self_revoked = self_revoked_keys(app_id, revocations);
    let revokers = authorized_key_revokers(app_id, rotations, revocations, &self_revoked);
    if revokers.contains_key(to_key) {
        return false;
    }
    if from_key == to_key {
        return true;
    }
    if self_revoked.contains(from_key) {
        return false;
    }
    let edges = build_rotation_edges(app_id, rotations, &self_revoked);
    let mut queue: VecDeque<Vec<&str>> = VecDeque::from([vec![from_key]]);
    let mut expansions = 0usize;
    while let Some(path) = queue.pop_front() {
        if path.len() > MAX_KEY_ROTATION_HOPS || expansions >= 1024 {
            continue;
        }
        expansions += 1;
        let Some(next_keys) = path.last().and_then(|cur| edges.get(cur)) else {
            continue;
        };
        for &next in next_keys {
            if path.contains(&next) {
                continue;
            }
            let mut next_path = Vec::with_capacity(path.len() + 1);
            next_path.extend_from_slice(&path);
            next_path.push(next);
            if next == to_key {
                let valid = next_path.iter().enumerate().all(|(idx, &key)| {
                    revokers.get(key).is_none_or(|signers| {
                        let suffix = &next_path[idx + 1..];
                        signers.iter().all(|s| {
                            suffix.contains(s)
                                || has_directed_rotation_path(
                                    app_id,
                                    to_key,
                                    s,
                                    rotations,
                                    &self_revoked,
                                )
                        })
                    })
                });
                if valid {
                    return true;
                }
                continue;
            }
            if !self_revoked.contains(next) {
                queue.push_back(next_path);
            }
        }
    }
    false
}
