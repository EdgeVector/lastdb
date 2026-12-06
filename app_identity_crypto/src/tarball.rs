//! Publisher-signed source tarball statements (`lastdb:app-tarball:v1`).

use crate::{
    canonicalize, list::valid_sha, sign, valid_app_id, verify, verify_delegation,
    verifying_key_from_base64, ListEntry, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use exemem_cloud_api::registry::{
    RegistryTarballMeta, APP_TARBALL_KIND, MAX_APP_TARBALL_BYTES,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};

/// Map key used in `list_version: 2` top-level `tarballs` objects (`<app_id>@<sha>`).
#[must_use]
pub fn tarball_key(app_id: &str, sha: &str) -> String {
    format!("{app_id}@{sha}")
}

/// True iff `value` is a 64-character lowercase hexadecimal SHA-256 digest.
#[must_use]
pub fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// Build the canonical JSON statement signed by the publisher (or delegated CI key)
/// to authenticate a mirrored source tarball.
#[must_use]
pub fn tarball_statement(app_id: &str, sha: &str, tarball_sha256: &str, size: u64) -> Value {
    json!({
        "kind": APP_TARBALL_KIND,
        "app_id": app_id,
        "sha": sha,
        "tarball_sha256": tarball_sha256,
        "size": size,
    })
}

/// Sign a mirrored source tarball statement with `signing_key` and return base64 signature.
pub fn sign_tarball(
    signing_key: &SigningKey,
    app_id: &str,
    sha: &str,
    tarball_sha256: &str,
    size: u64,
) -> Result<String, String> {
    let statement = tarball_statement(app_id, sha, tarball_sha256, size);
    let bytes = canonicalize(&statement).map_err(|e| e.to_string())?;
    Ok(BASE64.encode(sign(signing_key, &bytes)))
}

/// Verify a [`RegistryTarballMeta`] entry against `app_id`, `sha`, size bounds,
/// and its publisher (or delegated) Ed25519 signature.
pub fn verify_tarball_meta(
    app_id: &str,
    sha: &str,
    meta: &RegistryTarballMeta,
) -> Result<(), String> {
    if !valid_app_id(app_id) || !valid_sha(sha) {
        return Err("invalid registry tarball key".into());
    }
    if !valid_sha256_hex(&meta.sha256) || meta.size == 0 || meta.size > MAX_APP_TARBALL_BYTES as u64
    {
        return Err(format!("invalid tarball metadata for {app_id}@{sha}"));
    }
    let key = match &meta.publisher_delegation {
        Some(delegation) => verify_delegation(&meta.publisher_key, delegation, Some(app_id))
            .map_err(|e| format!("invalid tarball publisher delegation for {app_id}: {e}"))?,
        None => verifying_key_from_base64(&meta.publisher_key)
            .map_err(|e| format!("invalid tarball publisher key for {app_id}: {e}"))?,
    };
    let raw = BASE64
        .decode(&meta.publisher_sig)
        .map_err(|e| format!("invalid tarball signature base64 for {app_id}: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw
        .try_into()
        .map_err(|_| format!("tarball signature must be 64 bytes for {app_id}"))?;
    let bytes = canonicalize(&tarball_statement(app_id, sha, &meta.sha256, meta.size))
        .map_err(|e| e.to_string())?;
    verify(&key, &sig, &bytes)
        .map_err(|_| format!("tarball signature does not verify for {app_id}@{sha}"))
}

pub(crate) fn validate_tarballs(
    tarballs: &BTreeMap<String, RegistryTarballMeta>,
    apps: &[ListEntry],
    releases: &[ListEntry],
) -> Result<(), String> {
    if tarballs.is_empty() {
        return Ok(());
    }
    let mut expected_publishers: BTreeMap<(&str, &str), HashSet<&str>> = BTreeMap::new();
    for entry in apps.iter().chain(releases) {
        expected_publishers
            .entry((entry.app_id.as_str(), entry.sha.as_str()))
            .or_default()
            .insert(entry.publisher_key.as_str());
    }
    for (key, meta) in tarballs {
        let Some((app_id, sha)) = key.split_once('@') else {
            return Err("invalid registry tarball key".into());
        };
        verify_tarball_meta(app_id, sha, meta)?;
        if let Some(publishers) = expected_publishers.get(&(app_id, sha)) {
            if !publishers.contains(meta.publisher_key.as_str()) {
                return Err(format!(
                    "tarball publisher key does not match release entry for {app_id}"
                ));
            }
        }
    }
    Ok(())
}
