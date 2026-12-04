//! Authenticate and validate canonical signed registry wire declarations.
use crate::{
    canonicalize, verify, verify_signed_bytes, DependencyDeclaration, DependencyRequirements,
    IndexSignature, VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES, SIGNATURE_LEN,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
pub use exemem_cloud_api::registry::{
    VersionedInterfaceListDoc as InterfaceList, VersionedInterfaceListEntry as ListEntry,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
const MAX_LIST_APPS: usize = 500;
/// Largest dependency declaration accepted by a publisher or reader.
pub const MAX_DEPENDENCIES: usize = 256;

fn entry_signed_fields(entry: &ListEntry) -> Value {
    let mut fields = json!({
        "app_id": entry.app_id, "channel": entry.channel, "app_version": entry.app_version,
        "source": entry.source, "sha": entry.sha, "api_version": entry.api_version,
        "lastdb_build": entry.lastdb_build,
    });
    if let Some(version) = entry.outbox_format_version {
        fields["outbox_format_version"] = json!(version);
    }
    if let Some(audience) = &entry.audience {
        fields["audience"] = json!(audience);
    }
    if let Some(access) = &entry.access {
        fields["access"] = json!(access);
    }
    if let Some(dependencies) = &entry.dependencies {
        fields["dependencies"] = json!(dependencies);
    }
    if let Some(indexers) = &entry.indexers {
        fields["indexers"] = json!(indexers);
    }
    if let Some(indexer) = entry.indexer {
        fields["indexer"] = json!(indexer);
    }
    if let Some(delegation) = &entry.publisher_delegation {
        fields["publisher_delegation"] = json!(delegation);
    }
    fields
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
    let bytes = canonicalize(&entry_signed_fields(entry)).map_err(|e| e.to_string())?;
    verify(&key, &signature, &bytes)
        .map_err(|_| format!("publisher signature does not verify for {}", entry.app_id))
}
/// Authenticate exact list bytes, then validate every publisher statement and dependency.
pub fn load_interface_list(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    if bytes.len() > MAX_LIST_BYTES {
        return Err("registry list exceeds 2 MiB".into());
    }
    let signature: IndexSignature =
        serde_json::from_slice(signature_bytes).map_err(|e| e.to_string())?;
    verify_signed_bytes(trust, bytes, &signature)?;
    let list: InterfaceList =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid registry list: {e}"))?;
    validate_interface_list(&list, channel, api_version)?;
    Ok(list)
}

fn validate_interface_list(
    list: &InterfaceList,
    channel: &str,
    api_version: u32,
) -> Result<(), String> {
    if !matches!(
        list.list_version,
        exemem_cloud_api::registry::INTERFACE_LIST_VERSION
            | exemem_cloud_api::registry::INTERFACE_RELEASE_LIST_VERSION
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
    if list.list_version == 1 && !list.releases.is_empty() {
        return Err("release history requires registry list version 2".into());
    }
    let mut seen = HashSet::new();
    for entry in &list.apps {
        if !seen.insert(&entry.app_id) {
            return Err("registry list has an invalid or duplicate app entry".into());
        }
        validate_entry(list, entry, channel, api_version)?;
    }
    #[derive(PartialEq, Eq)]
    struct ReleaseIdentity<'a> {
        source: &'a str,
        sha: &'a str,
        publisher_key: &'a str,
    }
    let mut releases = HashSet::new();
    let mut identities: BTreeMap<(&str, &str), (ReleaseIdentity<'_>, bool)> = BTreeMap::new();
    for entry in list.apps.iter().chain(&list.releases) {
        if !seen.contains(&entry.app_id) {
            return Err("release history names an unlisted app".into());
        }
        validate_entry(list, entry, channel, api_version)?;
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(crate::Dependencies::is_versioned);
        let key = (entry.app_id.as_str(), entry.app_version.as_str());
        let identity = ReleaseIdentity {
            source: entry.source.as_str(),
            sha: entry.sha.as_str(),
            publisher_key: entry.publisher_key.as_str(),
        };
        if let Some((old_identity, old_versioned)) = identities.get_mut(&key) {
            if (*old_versioned || versioned) && *old_identity != identity {
                return Err(
                    "one app version names different source or publisher identities".into(),
                );
            }
            *old_versioned |= versioned;
        } else {
            identities.insert(key, (identity, versioned));
        }
    }
    for entry in &list.releases {
        if !releases.insert((&entry.app_id, &entry.app_version)) {
            return Err("registry release history contains duplicate versions".into());
        }
    }
    Ok(())
}

fn validate_entry(
    list: &InterfaceList,
    entry: &ListEntry,
    channel: &str,
    api: u32,
) -> Result<(), String> {
    if entry.channel != channel
        || entry.api_version != api
        || entry.status != "listed"
        || !valid_app_id(&entry.app_id)
        || !crate::valid_app_version(&entry.app_version)
        || !valid_sha(&entry.sha)
        || !valid_source(&entry.source)
        || entry.outbox_format_version == Some(0)
        || entry.publisher_account.is_empty()
        || entry
            .audience
            .as_deref()
            .is_some_and(|v| v != "public" && v != "private")
        || entry
            .access
            .as_ref()
            .is_some_and(|a| !crate::access_well_formed(a))
    {
        return Err("registry list has an invalid app entry".into());
    }
    entry.dependency_requirements()?;
    if entry.indexer == Some(false)
        || entry
            .indexers
            .as_ref()
            .is_some_and(|ids| !valid_dependencies(&entry.app_id, ids))
    {
        return Err("invalid signed indexer declaration".into());
    }
    if list.list_version == 1
        && entry
            .dependencies
            .as_ref()
            .is_some_and(crate::Dependencies::is_versioned)
    {
        return Err("versioned dependencies require registry list version 2".into());
    }
    if list.list_version == 1 && entry.publisher_delegation.is_some() {
        return Err("delegated publisher signatures require registry list version 2".into());
    }
    verify_entry(entry)
}
/// Shape check for a listing or manifest `dependencies` array.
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

fn valid_sha(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// A safe path segment for app installation.
#[must_use]
pub fn valid_app_id(value: &str) -> bool {
    (1..=40).contains(&value.len())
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
