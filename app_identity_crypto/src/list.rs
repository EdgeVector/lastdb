//! Authenticate and validate canonical signed registry wire declarations.
use crate::{
    canonicalize,
    list_compat::{decode_v2_entries, IncompatibleEntry},
    verify, verify_signed_bytes, DependencyDeclaration, DependencyRequirements, IndexSignature,
    VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES, SIGNATURE_LEN,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use exemem_cloud_api::registry::RegistryListDoc;
pub use exemem_cloud_api::registry::{
    VersionedInterfaceListDoc as InterfaceList, VersionedInterfaceListEntry as ListEntry,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
const MAX_LIST_APPS: usize = 500;
/// Largest detached list signature envelope accepted before JSON parsing.
const MAX_SIGNATURE_BYTES: usize = 4096;
/// Largest dependency declaration accepted by a publisher or reader.
pub const MAX_DEPENDENCIES: usize = 256;

/// Verified interface list alongside any v2 entries quarantined because they
/// carry unknown fields or a newer field shape that this build cannot verify.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedInterfaceList {
    /// Verified catalogue containing only entries validated by this build.
    pub list: InterfaceList,
    /// V2 entries skipped instead of rejecting the entire catalogue.
    pub incompatible: Vec<IncompatibleEntry>,
}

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
/// Authenticate exact list bytes, validate every known entry, and quarantine
/// v2 entries that require unknown fields or an unrecognized future format.
pub fn load_interface_list_detailed(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if signature_bytes.len() > MAX_SIGNATURE_BYTES {
        return Err("registry list signature exceeds 4 KiB".into());
    }
    let signature: IndexSignature =
        serde_json::from_slice(signature_bytes).map_err(|e| e.to_string())?;
    load_interface_list_with_signature(bytes, &signature, trust, channel, api_version)
}

fn load_interface_list_with_signature(
    bytes: &[u8],
    signature: &IndexSignature,
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if bytes.len() > MAX_LIST_BYTES {
        return Err("registry list exceeds 2 MiB".into());
    }
    verify_signed_bytes(trust, bytes, signature)?;
    let raw: RegistryListDoc<Value> =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid registry list: {e}"))?;
    validate_and_decode_list(raw, channel, api_version)
}

/// Authenticate an atomic `{ payload, signature }` signed interface list bundle,
/// then validate every publisher statement and dependency.
pub fn load_interface_list_bundle(
    envelope_bytes: &[u8],
    trust: &VerifyingKey,
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    let (bytes, signature) = crate::decode_signed_bundle(envelope_bytes)?;
    load_interface_list_with_signature(&bytes, &signature, trust, channel, api_version)
        .map(|loaded| loaded.list)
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
    raw: RegistryListDoc<Value>,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if !matches!(
        raw.list_version,
        exemem_cloud_api::registry::INTERFACE_LIST_VERSION
            | exemem_cloud_api::registry::INTERFACE_RELEASE_LIST_VERSION
    ) || raw.channel != channel
        || raw.api_version != api_version
        || api_version == 0
    {
        return Err(
            "registry list does not match the requested channel and app API version".into(),
        );
    }
    if raw
        .environment
        .as_deref()
        .is_some_and(|env| env != "prod" && env != "dev")
    {
        return Err("registry list names an unrecognized environment".into());
    }
    if raw.apps.len() > MAX_LIST_APPS || raw.releases.len() > 4096 {
        return Err("registry list exceeds 500 apps".into());
    }
    if raw.list_version == 1 && !raw.releases.is_empty() {
        return Err("release history requires registry list version 2".into());
    }
    if raw.list_version == 1 && !raw.tarballs.is_empty() {
        return Err("tarballs require registry list version 2".into());
    }
    let (apps, releases, incompatible) = if raw.list_version == 1 {
        let mut apps = Vec::with_capacity(raw.apps.len());
        let mut seen = HashSet::new();
        for value in raw.apps {
            let entry: ListEntry =
                serde_json::from_value(value).map_err(|e| format!("invalid registry list: {e}"))?;
            if !seen.insert(entry.app_id.clone()) {
                return Err("registry list has an invalid or duplicate app entry".into());
            }
            validate_entry_fields(1, &entry, channel, api_version)?;
            verify_entry(&entry)?;
            apps.push(entry);
        }
        (apps, Vec::new(), Vec::new())
    } else {
        let decoded = decode_v2_entries(
            &raw.apps,
            &raw.releases,
            channel,
            api_version,
            |entry| validate_entry_fields(2, entry, channel, api_version),
            verify_entry,
        )?;
        check_release_identities(&decoded.0, &decoded.1)?;
        validate_tarballs(&raw.tarballs, &decoded.0, &decoded.1)?;
        decoded
    };
    Ok(LoadedInterfaceList {
        list: InterfaceList {
            list_version: raw.list_version,
            channel: raw.channel,
            api_version: raw.api_version,
            generated_at: raw.generated_at,
            expires_at: raw.expires_at,
            environment: raw.environment,
            seq: raw.seq,
            apps,
            releases,
            tarballs: raw.tarballs,
        },
        incompatible,
    })
}

fn validate_tarballs(
    tarballs: &BTreeMap<String, crate::RegistryTarballMeta>,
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
        crate::verify_tarball_meta(app_id, sha, meta)?;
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

fn check_release_identities(apps: &[ListEntry], releases: &[ListEntry]) -> Result<(), String> {
    #[derive(PartialEq, Eq)]
    struct ReleaseIdentity<'a> {
        source: &'a str,
        sha: &'a str,
        publisher_key: &'a str,
    }
    let mut identities: BTreeMap<(&str, &str), (ReleaseIdentity<'_>, bool)> = BTreeMap::new();
    for entry in apps.iter().chain(releases) {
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
    Ok(())
}

fn validate_entry_fields(
    list_version: u32,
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
    if list_version == 1
        && entry
            .dependencies
            .as_ref()
            .is_some_and(crate::Dependencies::is_versioned)
    {
        return Err("versioned dependencies require registry list version 2".into());
    }
    if list_version == 1 && entry.publisher_delegation.is_some() {
        return Err("delegated publisher signatures require registry list version 2".into());
    }
    Ok(())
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

pub(crate) fn valid_sha(value: &str) -> bool {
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
