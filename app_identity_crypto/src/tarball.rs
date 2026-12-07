//! Publisher-signed source tarball statements (`lastdb:app-tarball:v1`).

use crate::{
    canonicalize, list::valid_sha, sign, valid_app_id, verify, verify_delegation,
    verifying_key_from_base64, ListEntry, PublisherDelegation, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use exemem_cloud_api::registry::{
    RegistryTarballMeta, APP_TARBALL_KIND, MAX_APP_TARBALL_BYTES,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};

const KNOWN_TARBALL_FIELDS: &[&str] = &[
    "sha256",
    "size",
    "publisher_key",
    "publisher_sig",
    "publisher_delegation",
];
const KNOWN_DELEGATION_FIELDS: &[&str] = &["delegate_key", "app_id", "root_sig"];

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

fn delegation_allows_quarantine(val: &Value) -> bool {
    if val.as_array().is_some_and(|arr| {
        !arr.is_empty()
            && arr
                .iter()
                .all(|e| e.as_object().is_some_and(|m| !m.is_empty()))
    }) {
        return true;
    }
    val.as_object().is_some_and(|m| {
        m.keys()
            .any(|k| !KNOWN_DELEGATION_FIELDS.contains(&k.as_str()))
            && m.get("delegate_key").is_none_or(Value::is_string)
            && m.get("root_sig").is_none_or(Value::is_string)
            && m.get("app_id").is_none_or(|v| v.is_null() || v.is_string())
    })
}

fn tarball_semantic_unknown_fields(meta_obj: &Map<String, Value>) -> Vec<String> {
    let mut unknown = Vec::new();
    for (key, val) in meta_obj {
        let allowed = KNOWN_TARBALL_FIELDS.contains(&key.as_str())
            || (!key.contains('.') && key.starts_with("display_") && val.is_string());
        if !allowed {
            unknown.push(key.clone());
        }
    }
    if let Some(del) = meta_obj
        .get("publisher_delegation")
        .filter(|v| !v.is_null())
    {
        if let Some(del_obj) = del.as_object() {
            for key in del_obj.keys() {
                if !KNOWN_DELEGATION_FIELDS.contains(&key.as_str()) {
                    unknown.push(format!("publisher_delegation.{key}"));
                }
            }
        } else if delegation_allows_quarantine(del) {
            unknown.push("publisher_delegation".into());
        }
    }
    unknown.sort();
    unknown
}

pub(crate) type DecodedTarballs = (BTreeMap<String, RegistryTarballMeta>, Vec<(String, String)>);

pub(crate) fn decode_v2_tarballs(
    raw_tarballs: &Map<String, Value>,
    apps: &[ListEntry],
    releases: &[ListEntry],
    already_quarantined: &HashSet<String>,
) -> Result<DecodedTarballs, String> {
    if raw_tarballs.is_empty() {
        return Ok((BTreeMap::new(), Vec::new()));
    }
    let mut expected_publishers: BTreeMap<(&str, &str), HashSet<&str>> = BTreeMap::new();
    for entry in apps.iter().chain(releases) {
        expected_publishers
            .entry((entry.app_id.as_str(), entry.sha.as_str()))
            .or_default()
            .insert(entry.publisher_key.as_str());
    }
    let mut verified = BTreeMap::new();
    let mut quarantined = Vec::new();
    for (key, raw_meta) in raw_tarballs {
        let Some((app_id, sha)) = key.split_once('@') else {
            return Err("invalid registry tarball key".into());
        };
        if !valid_app_id(app_id) || !valid_sha(sha) {
            return Err("invalid registry tarball key".into());
        }
        let Some(meta_obj) = raw_meta.as_object() else {
            return Err(format!("invalid tarball metadata for {key}"));
        };
        let (Some(sha256), Some(size), Some(pub_key), Some(_sig)) = (
            meta_obj.get("sha256").and_then(Value::as_str),
            meta_obj.get("size").and_then(Value::as_u64),
            meta_obj.get("publisher_key").and_then(Value::as_str),
            meta_obj.get("publisher_sig").and_then(Value::as_str),
        ) else {
            return Err(format!("invalid tarball metadata for {key}"));
        };
        if !valid_sha256_hex(sha256) || size == 0 || size > MAX_APP_TARBALL_BYTES as u64 {
            return Err(format!("invalid tarball metadata for {key}"));
        }
        if let Some(publishers) = expected_publishers.get(&(app_id, sha)) {
            if !publishers.contains(pub_key) {
                return Err(format!(
                    "tarball publisher key does not match release entry for {app_id}"
                ));
            }
        }
        if already_quarantined.contains(app_id) {
            continue;
        }
        let unknown = tarball_semantic_unknown_fields(meta_obj);
        let del_ok = meta_obj
            .get("publisher_delegation")
            .filter(|v| !v.is_null())
            .is_none_or(|v| {
                serde_json::from_value::<PublisherDelegation>(v.clone()).is_ok()
                    || delegation_allows_quarantine(v)
            });
        match serde_json::from_value::<RegistryTarballMeta>(raw_meta.clone()) {
            Ok(meta) => match verify_tarball_meta(app_id, sha, &meta) {
                Ok(()) if unknown.is_empty() => {
                    verified.insert(key.clone(), meta);
                }
                Ok(()) | Err(_) if !unknown.is_empty() => {
                    quarantined.push((
                        app_id.to_owned(),
                        format!(
                            "tarball metadata carries unrecognized field(s) ({})",
                            unknown.join(", ")
                        ),
                    ));
                }
                Ok(()) => {}
                Err(err) => return Err(err),
            },
            Err(de_err) if !unknown.is_empty() && del_ok => {
                quarantined.push((
                    app_id.to_owned(),
                    format!("tarball metadata uses newer registry format: {de_err}"),
                ));
            }
            Err(de_err) => return Err(format!("invalid registry list: {de_err}")),
        }
    }
    Ok((verified, quarantined))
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
