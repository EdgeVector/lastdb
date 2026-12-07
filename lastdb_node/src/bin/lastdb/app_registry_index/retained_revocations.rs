//! Monotonic retention of publisher-signed app revocations across catalog updates.
//!
//! Each revocation is self-authenticating under the publisher's Ed25519 key and
//! bound to `(channel, api_version)`. Retaining verified revocations per cached
//! `(source, channel, api)` prevents a newer catalog `seq` that omits an older
//! revocation entry from resurrecting a revoked release or publisher key.

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use app_identity_crypto::{verify_revocation, SignedAppRevocation};

use super::str_err;

fn revocations_path(parent: &Path, api: u32) -> PathBuf {
    parent.join(format!("{api}.revocations.json"))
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
        write_atomic(&path, parent, &retained)?;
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

fn write_atomic(
    path: &Path,
    parent: &Path,
    revocations: &[SignedAppRevocation],
) -> Result<(), String> {
    let tmp = path.with_extension(format!("rev.{}.tmp", std::process::id()));
    let encoded = serde_json::to_vec(revocations).map_err(str_err)?;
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
