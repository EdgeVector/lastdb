//! Authenticate and validate canonical signed registry wire declarations.
use crate::{
    canonicalize, list_compat::check_release_identities, list_compat::validate_entry_fields,
    tarball::decode_v2_tarballs, verify, verify_detached_index_signature_with_key,
    verify_index_envelope_with_key, verify_key_rotation, verify_revocation, VerifyingKey,
    LIST_CHANNELS, MAX_LIST_BYTES, SIGNATURE_LEN,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
pub use lastdb_cloud_api::registry::{
    EntrySignedFields, VersionedInterfaceListDoc as InterfaceList,
    VersionedInterfaceListEntry as ListEntry,
};
use serde::Serialize;
use std::collections::HashSet;

const MAX_LIST_APPS: usize = 500;

/// Verified interface list. `incompatible` is empty: unknown fields refuse the catalogue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedInterfaceList {
    /// Verified catalogue containing only entries validated by this build.
    pub list: InterfaceList,
    /// Reserved for callers; always empty under closed contract decode.
    pub incompatible: Vec<IncompatibleEntry>,
}

/// Placeholder kept for callers that still name quarantined entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncompatibleEntry {
    /// The app id declared by the entry.
    pub app_id: String,
    /// The SemVer app version declared by the entry, when present.
    pub app_version: Option<String>,
    /// True when the entry appeared in the current `apps` array.
    pub in_apps: bool,
    /// Human-readable explanation.
    pub reason: String,
}

fn entry_signed_fields(entry: &ListEntry) -> EntrySignedFields {
    EntrySignedFields {
        app_id: entry.app_id.clone(),
        channel: entry.channel.clone(),
        app_version: entry.app_version.clone(),
        source: entry.source.clone(),
        sha: entry.sha.clone(),
        api_version: entry.api_version,
        lastdb_build: entry.lastdb_build.clone(),
        audience: entry.audience.clone(),
        access: entry.access.clone(),
        dependencies: entry.dependencies.clone(),
        indexers: entry.indexers.clone(),
        indexer: entry.indexer,
        publisher_delegation: entry.publisher_delegation.clone(),
    }
}

fn canonicalize_typed<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let as_value = serde_json::to_value(value).map_err(|e| e.to_string())?;
    canonicalize(&as_value).map_err(|e| e.to_string())
}

fn verify_entry(entry: &ListEntry) -> Result<(), String> {
    let key = match &entry.publisher_delegation {
        Some(delegation) => {
            crate::verify_delegation(&entry.publisher_key, delegation, Some(&entry.app_id))
                .map_err(|e| format!("invalid publisher delegation for {}: {e}", entry.app_id))?
        }
        None => crate::verifying_key_from_base64(&entry.publisher_key)
            .map_err(|e| format!("invalid publisher key for {}: {e}", entry.app_id))?,
    };
    let raw = BASE64
        .decode(&entry.publisher_sig)
        .map_err(|e| e.to_string())?;
    let signature: [u8; SIGNATURE_LEN] = raw
        .try_into()
        .map_err(|_| "publisher signature must be 64 bytes")?;
    let bytes = canonicalize_typed(&entry_signed_fields(entry))?;
    verify(&key, &signature, &bytes)
        .map_err(|_| format!("publisher signature does not verify for {}", entry.app_id))
}

/// Authenticate exact list bytes and validate every entry as the closed contract type.
pub fn load_interface_list_detailed(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    verify_detached_index_signature_with_key(bytes, signature_bytes, trust, MAX_LIST_BYTES)?;
    parse_and_validate_list(bytes, channel, api_version)
}

fn parse_and_validate_list(
    bytes: &[u8],
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    let list: InterfaceList =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid registry list: {e}"))?;
    validate_and_decode_list(list, channel, api_version)
}

/// Authenticate an atomic `{ payload, signature }` signed interface list bundle,
/// then validate every publisher statement and dependency.
pub fn load_interface_list_bundle(
    envelope_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    load_interface_list_bundle_with_bytes(envelope_bytes, trust, channel, api_version)
        .map(|(list, _)| list)
}

/// Authenticate an atomic `{ payload, signature }` signed interface list bundle,
/// validate every publisher statement and dependency, and return both the
/// decoded list and the verified raw JSON payload bytes.
pub fn load_interface_list_bundle_with_bytes(
    envelope_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<(InterfaceList, Vec<u8>), String> {
    let bytes = verify_index_envelope_with_key(envelope_bytes, trust, MAX_LIST_BYTES)?;
    let list = parse_and_validate_list(&bytes, channel, api_version)?.list;
    Ok((list, bytes))
}

/// Authenticate exact list bytes, then validate every publisher statement and dependency.
pub fn load_interface_list(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    load_interface_list_detailed(bytes, signature_bytes, trust, channel, api_version)
        .map(|loaded| loaded.list)
}

fn validate_and_decode_list(
    mut list: InterfaceList,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if !matches!(
        list.list_version,
        lastdb_cloud_api::registry::INTERFACE_LIST_VERSION
            | lastdb_cloud_api::registry::INTERFACE_RELEASE_LIST_VERSION
    ) || list.channel != channel
        || list.api_version != api_version
        || api_version == 0
    {
        return Err(
            "registry list does not match the requested channel and app API version".into(),
        );
    }
    if list
        .environment
        .as_deref()
        .is_some_and(|env| env != "prod" && env != "dev")
    {
        return Err("registry list names an unrecognized environment".into());
    }
    if list.apps.len() > MAX_LIST_APPS || list.releases.len() > 4096 {
        return Err("registry list exceeds 500 apps".into());
    }
    if list.list_version == 1 {
        return decode_v1_list(list, channel, api_version);
    }
    for rotation in &list.key_rotations {
        verify_key_rotation(rotation)?;
    }
    for revocation in &list.revocations {
        verify_revocation(revocation, channel, api_version)?;
    }
    let mut seen_apps = HashSet::new();
    for entry in &list.apps {
        if !seen_apps.insert(entry.app_id.clone()) {
            return Err("registry list has an invalid or duplicate app entry".into());
        }
        validate_entry_fields(2, entry, channel, api_version)?;
        verify_entry(entry)?;
    }
    let mut seen_releases = HashSet::new();
    for entry in &list.releases {
        if !seen_apps.contains(&entry.app_id) {
            return Err("release history names an unlisted app".into());
        }
        if !seen_releases.insert((entry.app_id.clone(), entry.app_version.clone())) {
            return Err("registry release history contains duplicate versions".into());
        }
        validate_entry_fields(2, entry, channel, api_version)?;
        verify_entry(entry)?;
    }
    check_release_identities(&list.apps, &list.releases)?;
    list.tarballs = decode_v2_tarballs(&list.tarballs, &list.apps, &list.releases)?;
    Ok(LoadedInterfaceList {
        list,
        incompatible: Vec::new(),
    })
}

fn decode_v1_list(
    list: InterfaceList,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if !list.releases.is_empty() {
        return Err("release history requires registry list version 2".into());
    }
    if !list.tarballs.is_empty() {
        return Err("tarballs require registry list version 2".into());
    }
    if !list.revocations.is_empty() {
        return Err("revocations require registry list version 2".into());
    }
    if !list.key_rotations.is_empty() {
        return Err("key_rotations require registry list version 2".into());
    }
    let mut seen = HashSet::new();
    for entry in &list.apps {
        if !seen.insert(entry.app_id.clone()) {
            return Err("registry list has an invalid or duplicate app entry".into());
        }
        validate_entry_fields(1, entry, channel, api_version)?;
        verify_entry(entry)?;
    }
    Ok(LoadedInterfaceList {
        list,
        incompatible: Vec::new(),
    })
}

/// Shape check for a listing `indexers` app id array.
#[must_use]
pub fn valid_dependencies(app_id: &str, dependencies: &[String]) -> bool {
    if dependencies.len() > MAX_DEPENDENCIES {
        return false;
    }
    let mut seen = HashSet::with_capacity(dependencies.len());
    for name in dependencies {
        if !valid_app_id(name) || name == app_id || !seen.insert(name.as_str()) {
            return false;
        }
    }
    true
}

pub(crate) fn valid_sha(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// A safe path segment for app installation (`"owner"` is reserved for the node owner).
#[must_use]
pub fn valid_app_id(value: &str) -> bool {
    (1..=40).contains(&value.len())
        && !value.eq_ignore_ascii_case("owner")
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Public GitHub source only; also prevents git option injection.
#[must_use]
pub fn valid_source(value: &str) -> bool {
    github_repo(value).is_some()
}

/// The `(owner, repo)` pair of a valid GitHub source URL, or `None` when refused.
#[must_use]
pub fn github_repo(value: &str) -> Option<(&str, &str)> {
    let repo = value
        .strip_prefix("https://github.com/")
        .and_then(|s| s.strip_suffix(".git"))?;
    let (owner, name) = repo.split_once('/')?;
    let segment_ok = |p: &str| {
        !p.is_empty()
            && p != "."
            && p != ".."
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    };
    (segment_ok(owner) && segment_ok(name)).then_some((owner, name))
}

/// A channel name is one of [`LIST_CHANNELS`].
pub fn validate_channel(channel: &str) -> Result<(), String> {
    if LIST_CHANNELS.contains(&channel) {
        Ok(())
    } else {
        Err(format!(
            "invalid channel '{channel}' (expected stable or next)"
        ))
    }
}

/// The path of one interface list: `<channel>/api/<app API version>.json`.
#[must_use]
pub fn interface_list_path(channel: &str, api_version: u32) -> String {
    format!("{channel}/api/{api_version}.json")
}

/// Largest dependency declaration accepted by a publisher or reader.
pub const MAX_DEPENDENCIES: usize = 256;
