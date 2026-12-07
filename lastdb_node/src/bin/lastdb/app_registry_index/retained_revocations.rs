//! Monotonic retention of publisher-signed app revocations and key rotations across catalog updates.
//!
//! Each revocation and rotation link is self-authenticating under the publisher's Ed25519 key.
//! Retaining verified links per cached `(source, channel, api)` prevents a newer catalog `seq`
//! that omits an older revocation or rotation from resurrecting a revoked release or breaking
//! continuity for subscribers upgrading across a rotated key.

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use app_identity_crypto::{
    verify_key_rotation, verify_revocation, SignedAppKeyRotation, SignedAppRevocation,
};

use super::str_err;

fn revocations_path(parent: &Path, api: u32) -> PathBuf {
    parent.join(format!("{api}.revocations.json"))
}

fn rotations_path(parent: &Path, api: u32) -> PathBuf {
    parent.join(format!("{api}.rotations.json"))
}

pub(super) fn merge_and_persist(
    parent: &Path,
    channel: &str,
    api: u32,
    prior_cached: &[SignedAppRevocation],
    current: &mut Vec<SignedAppRevocation>,
) -> Result<(), String> {
    let path = revocations_path(parent, api);
    let mut retained = read_verified(&path, channel, api)?;
    let initial_len = retained.len();

    for rev in prior_cached.iter().chain(current.iter()) {
        verify_revocation(rev, channel, api)?;
        if !retained.contains(rev) {
            retained.push(rev.clone());
        }
    }
    for rev in &retained {
        if !current.contains(rev) {
            current.push(rev.clone());
        }
    }
    if retained.len() > initial_len || (!retained.is_empty() && !path.exists()) {
        write_atomic_json(&path, parent, "rev", &retained)?;
    }
    Ok(())
}

pub(super) fn merge_into_cached(
    parent: &Path,
    channel: &str,
    api: u32,
    cached: &mut Vec<SignedAppRevocation>,
) -> Result<(), String> {
    let path = revocations_path(parent, api);
    for rev in read_verified(&path, channel, api)? {
        if !cached.contains(&rev) {
            cached.push(rev);
        }
    }
    Ok(())
}

pub(super) fn merge_and_persist_rotations(
    parent: &Path,
    api: u32,
    prior_cached: &[SignedAppKeyRotation],
    current: &mut Vec<SignedAppKeyRotation>,
) -> Result<(), String> {
    let path = rotations_path(parent, api);
    let mut retained = read_verified_rotations(&path)?;
    let initial_len = retained.len();

    for rot in prior_cached.iter().chain(current.iter()) {
        verify_key_rotation(rot)?;
        if !retained.contains(rot) {
            retained.push(rot.clone());
        }
    }
    for rot in &retained {
        if !current.contains(rot) {
            current.push(rot.clone());
        }
    }
    if retained.len() > initial_len || (!retained.is_empty() && !path.exists()) {
        write_atomic_json(&path, parent, "rot", &retained)?;
    }
    Ok(())
}

pub(super) fn merge_rotations_into_cached(
    parent: &Path,
    api: u32,
    cached: &mut Vec<SignedAppKeyRotation>,
) -> Result<(), String> {
    let path = rotations_path(parent, api);
    for rot in read_verified_rotations(&path)? {
        if !cached.contains(&rot) {
            cached.push(rot);
        }
    }
    Ok(())
}

fn read_verified(path: &Path, channel: &str, api: u32) -> Result<Vec<SignedAppRevocation>, String> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = fs::read(path).map_err(str_err)?;
    let stored: Vec<SignedAppRevocation> = serde_json::from_slice(&raw)
        .map_err(|e| format!("invalid retained revocations cache: {e}"))?;
    let mut verified = Vec::with_capacity(stored.len());
    for rev in stored {
        verify_revocation(&rev, channel, api)?;
        if !verified.contains(&rev) {
            verified.push(rev);
        }
    }
    Ok(verified)
}

fn read_verified_rotations(path: &Path) -> Result<Vec<SignedAppKeyRotation>, String> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = fs::read(path).map_err(str_err)?;
    let stored: Vec<SignedAppKeyRotation> = serde_json::from_slice(&raw)
        .map_err(|e| format!("invalid retained rotations cache: {e}"))?;
    let mut verified = Vec::with_capacity(stored.len());
    for rot in stored {
        verify_key_rotation(&rot)?;
        if !verified.contains(&rot) {
            verified.push(rot);
        }
    }
    Ok(verified)
}

fn write_atomic_json<T: serde::Serialize>(
    path: &Path,
    parent: &Path,
    tag: &str,
    items: &[T],
) -> Result<(), String> {
    let tmp = path.with_extension(format!("{tag}.{}.tmp", std::process::id()));
    let encoded = serde_json::to_vec(items).map_err(str_err)?;
    let mut opts = fs::OpenOptions::new();
    opts.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(disk_format::layout::PRIVATE_FILE_MODE);
    }
    let mut file = opts.open(&tmp).map_err(str_err)?;
    file.write_all(&encoded).map_err(str_err)?;
    file.sync_all().map_err(str_err)?;
    drop(file);
    fs::rename(&tmp, path).map_err(str_err)?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(str_err)
}

pub(super) fn newer_generated_at(current: Option<String>, candidate: &str) -> Option<String> {
    let Ok(at) = chrono::DateTime::parse_from_rfc3339(candidate) else {
        return current;
    };
    let keep = current
        .as_deref()
        .is_some_and(|prev| chrono::DateTime::parse_from_rfc3339(prev).is_ok_and(|old| old >= at));
    if keep {
        current
    } else {
        Some(candidate.to_owned())
    }
}

pub(super) fn note_stale_list(generated_at: &str) {
    let stale = chrono::DateTime::parse_from_rfc3339(generated_at)
        .is_ok_and(|stamp| chrono::Utc::now().signed_duration_since(stamp).num_days() >= 7);
    if stale {
        eprintln!("note: registry list was generated at {generated_at} (at least 7 days ago)");
    }
}

pub(super) fn merge_lower_api_level(
    top: &mut super::LoadedInterfaceList,
    loaded: super::LoadedInterfaceList,
) {
    for entry in loaded.list.apps {
        let shadowed = top.list.apps.iter().any(|e| e.app_id == entry.app_id)
            || top
                .incompatible
                .iter()
                .any(|inc| inc.in_apps && inc.app_id == entry.app_id);
        if !shadowed {
            top.list.apps.push(entry);
        }
    }
    for entry in loaded.list.releases {
        let shadowed = top
            .list
            .releases
            .iter()
            .any(|old| old.app_id == entry.app_id && old.app_version == entry.app_version)
            || top.incompatible.iter().any(|inc| {
                inc.app_id == entry.app_id
                    && (inc.app_version.as_deref() == Some(entry.app_version.as_str())
                        || (inc.in_apps && inc.app_version.is_none()))
            });
        if !shadowed {
            top.list.releases.push(entry);
        }
    }
    for inc in loaded.incompatible {
        let shadowed = if inc.in_apps {
            top.list.apps.iter().any(|e| e.app_id == inc.app_id)
                || top
                    .incompatible
                    .iter()
                    .any(|old| old.in_apps && old.app_id == inc.app_id)
        } else {
            top.list.releases.iter().any(|old| {
                old.app_id == inc.app_id
                    && inc.app_version.as_deref() == Some(old.app_version.as_str())
            }) || top
                .incompatible
                .iter()
                .any(|old| old.app_id == inc.app_id && old.app_version == inc.app_version)
        };
        if !shadowed {
            top.incompatible.push(inc);
        }
    }
    for (key, meta) in loaded.list.tarballs {
        top.list.tarballs.entry(key).or_insert(meta);
    }
    for rev in loaded.list.revocations {
        if !top.list.revocations.contains(&rev) {
            top.list.revocations.push(rev);
        }
    }
    for rot in loaded.list.key_rotations {
        if !top.list.key_rotations.contains(&rot) {
            top.list.key_rotations.push(rot);
        }
    }
    top.list.list_version = top.list.list_version.max(loaded.list.list_version);
}
