//! Publisher-signed source tarball statements (`lastdb:app-tarball:v1`).

use crate::{
    canonicalize, list::valid_sha, sign, valid_app_id, verify, verify_delegation,
    verifying_key_from_base64, ListEntry, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use lastdb_cloud_api::registry::{
    AppTarballStatement, RegistryTarballMeta, APP_TARBALL_KIND, MAX_APP_TARBALL_BYTES,
};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};

fn canonicalize_typed<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let as_value = serde_json::to_value(value).map_err(|e| e.to_string())?;
    canonicalize(&as_value).map_err(|e| e.to_string())
}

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

/// Build the canonical statement signed by the publisher (or delegated CI key)
/// to authenticate a mirrored source tarball.
#[must_use]
pub fn tarball_statement(
    app_id: &str,
    sha: &str,
    tarball_sha256: &str,
    size: u64,
) -> AppTarballStatement {
    AppTarballStatement::v1(app_id, sha, tarball_sha256, size)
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
    let bytes = canonicalize_typed(&statement)?;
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
    let bytes = canonicalize_typed(&tarball_statement(app_id, sha, &meta.sha256, meta.size))?;
    verify(&key, &sig, &bytes)
        .map_err(|_| format!("tarball signature does not verify for {app_id}@{sha}"))
}

pub(crate) fn decode_v2_tarballs(
    tarballs: &BTreeMap<String, RegistryTarballMeta>,
    apps: &[ListEntry],
    releases: &[ListEntry],
) -> Result<BTreeMap<String, RegistryTarballMeta>, String> {
    if tarballs.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut expected_publishers: BTreeMap<(&str, &str), HashSet<&str>> = BTreeMap::new();
    for entry in apps.iter().chain(releases) {
        expected_publishers
            .entry((entry.app_id.as_str(), entry.sha.as_str()))
            .or_default()
            .insert(entry.publisher_key.as_str());
    }
    let mut verified = BTreeMap::new();
    for (key, meta) in tarballs {
        let Some((app_id, sha)) = key.split_once('@') else {
            return Err("invalid registry tarball key".into());
        };
        if !valid_app_id(app_id) || !valid_sha(sha) {
            return Err("invalid registry tarball key".into());
        }
        if let Some(publishers) = expected_publishers.get(&(app_id, sha)) {
            if !publishers.contains(meta.publisher_key.as_str()) {
                return Err(format!(
                    "tarball publisher key does not match release entry for {app_id}"
                ));
            }
        }
        verify_tarball_meta(app_id, sha, meta)?;
        verified.insert(key.clone(), meta.clone());
    }
    Ok(verified)
}

pub(crate) fn valid_rfc3339(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() < 20 || bytes.len() > 64 {
        return false;
    }
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return false;
    }
    let parse_num = |slice: &[u8]| -> Option<u32> {
        std::str::from_utf8(slice)
            .ok()
            .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse().ok())
    };
    let (Some(year), Some(month), Some(day), Some(hour), Some(min), Some(sec)) = (
        parse_num(&bytes[0..4]),
        parse_num(&bytes[5..7]),
        parse_num(&bytes[8..10]),
        parse_num(&bytes[11..13]),
        parse_num(&bytes[14..16]),
        parse_num(&bytes[17..19]),
    ) else {
        return false;
    };
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    if day == 0 || day > max_day || hour > 23 || min > 59 || sec > 60 {
        return false;
    }
    let mut idx = 19;
    if bytes.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        while bytes.get(idx).is_some_and(u8::is_ascii_digit) {
            idx += 1;
        }
        if idx == start || idx - start > 9 {
            return false;
        }
    }
    match bytes.get(idx..) {
        Some([b'Z' | b'z']) => true,
        Some([b'+' | b'-', h1, h2, b':', m1, m2]) => {
            let oh = parse_num(&[*h1, *h2]);
            let om = parse_num(&[*m1, *m2]);
            oh.is_some_and(|h| h <= 23) && om.is_some_and(|m| m <= 59)
        }
        _ => false,
    }
}
