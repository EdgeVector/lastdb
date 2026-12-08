//! Authenticate and validate canonical signed registry wire declarations.
use crate::{
    canonicalize,
    list_compat::{
        check_release_identities, decode_v2_entries, quarantine_app_by_id, validate_entry_fields,
        IncompatibleEntry,
    },
    revocation::{inspect_v2_revocations, FutureRevocation},
    rotation::signer_authorized_for_publisher,
    rotation_compat::{inspect_v2_rotations, parse_raw_list_doc, FutureRotation, RawListDoc},
    tarball::decode_v2_tarballs,
    verify, verify_detached_index_signature_with_key, verify_index_envelope_with_key, VerifyingKey,
    LIST_CHANNELS, MAX_LIST_BYTES, SIGNATURE_LEN,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
pub use lastdb_cloud_api::registry::{
    VersionedInterfaceListDoc as InterfaceList, VersionedInterfaceListEntry as ListEntry,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
const MAX_LIST_APPS: usize = 500;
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
    verify_detached_index_signature_with_key(bytes, signature_bytes, trust, MAX_LIST_BYTES)?;
    parse_and_validate_list(bytes, channel, api_version)
}

fn parse_and_validate_list(
    bytes: &[u8],
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    let raw = parse_raw_list_doc(bytes)?;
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
    raw: RawListDoc,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if !matches!(
        raw.list_version,
        lastdb_cloud_api::registry::INTERFACE_LIST_VERSION
            | lastdb_cloud_api::registry::INTERFACE_RELEASE_LIST_VERSION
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
    if raw.list_version == 1 {
        return decode_v1_list(raw, channel, api_version);
    }
    let (key_rotations, future_rots) = inspect_v2_rotations(&raw.key_rotations)?;
    let (revocations, future_revs) =
        inspect_v2_revocations(&raw.revocations, channel, api_version)?;
    let (mut apps, mut releases, mut incompatible) = decode_v2_entries(
        &raw.apps,
        &raw.releases,
        channel,
        api_version,
        |entry| validate_entry_fields(2, entry, channel, api_version),
        verify_entry,
    )?;
    check_release_identities(&apps, &releases)?;
    let already_quarantined: HashSet<String> =
        incompatible.iter().map(|inc| inc.app_id.clone()).collect();
    let (mut tarballs, tarball_quarantines) =
        decode_v2_tarballs(&raw.tarballs, &apps, &releases, &already_quarantined)?;
    apply_v2_quarantines(
        (&mut apps, &mut releases, &mut tarballs, &mut incompatible),
        (&key_rotations, &revocations),
        tarball_quarantines,
        future_revs,
        future_rots,
    );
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
            tarballs,
            revocations,
            key_rotations,
        },
        incompatible,
    })
}

type MutableV2Catalog<'a> = (
    &'a mut Vec<ListEntry>,
    &'a mut Vec<ListEntry>,
    &'a mut BTreeMap<String, crate::RegistryTarballMeta>,
    &'a mut Vec<IncompatibleEntry>,
);

fn apply_v2_quarantines(
    (apps, releases, tarballs, incompatible): MutableV2Catalog<'_>,
    (key_rotations, revocations): (
        &[crate::SignedAppKeyRotation],
        &[crate::SignedAppRevocation],
    ),
    tarball_quarantines: Vec<(String, String)>,
    future_revs: Vec<FutureRevocation>,
    future_rots: Vec<FutureRotation>,
) {
    for (app_id, reason) in tarball_quarantines {
        quarantine_app_by_id(&app_id, reason, apps, releases, tarballs, incompatible);
    }
    for (rev_app_id, rev_signer, reason) in future_revs {
        let authorized = apps.iter().chain(releases.iter()).any(|entry| {
            entry.app_id == rev_app_id
                && signer_authorized_for_publisher(
                    &rev_app_id,
                    &entry.publisher_key,
                    &rev_signer,
                    key_rotations,
                    revocations,
                )
        }) || incompatible.iter().any(|inc| inc.app_id == rev_app_id);
        if authorized {
            quarantine_app_by_id(&rev_app_id, reason, apps, releases, tarballs, incompatible);
        }
    }
    for (rot_app_id, rot_old_key, reason) in future_rots {
        let authorized = apps.iter().chain(releases.iter()).any(|entry| {
            entry.app_id == rot_app_id
                && signer_authorized_for_publisher(
                    &rot_app_id,
                    &entry.publisher_key,
                    &rot_old_key,
                    key_rotations,
                    revocations,
                )
        }) || key_rotations
            .iter()
            .any(|rot| rot.app_id == rot_app_id && rot.new_publisher_key == rot_old_key)
            || incompatible.iter().any(|inc| inc.app_id == rot_app_id);
        if authorized {
            quarantine_app_by_id(&rot_app_id, reason, apps, releases, tarballs, incompatible);
        }
    }
}

fn decode_v1_list(
    raw: RawListDoc,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if !raw.releases.is_empty() {
        return Err("release history requires registry list version 2".into());
    }
    if !raw.tarballs.is_empty() {
        return Err("tarballs require registry list version 2".into());
    }
    if !raw.revocations.is_empty() {
        return Err("revocations require registry list version 2".into());
    }
    if !raw.key_rotations.is_empty() {
        return Err("key_rotations require registry list version 2".into());
    }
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
    Ok(LoadedInterfaceList {
        list: InterfaceList {
            list_version: 1,
            channel: raw.channel,
            api_version: raw.api_version,
            generated_at: raw.generated_at,
            expires_at: raw.expires_at,
            environment: raw.environment,
            seq: raw.seq,
            apps,
            releases: Vec::new(),
            tarballs: BTreeMap::new(),
            revocations: Vec::new(),
            key_rotations: Vec::new(),
        },
        incompatible: Vec::new(),
    })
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
