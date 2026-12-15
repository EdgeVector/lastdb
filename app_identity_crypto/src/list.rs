//! Authenticate and read signed app lists (`/lists/v3`).
//!
//! The list is verified as a whole under the registry key, then each entry on its own under its
//! publisher key, over the exact statement bytes the publisher sent. An entry that does not
//! verify, does not parse, or names another channel or app API version is skipped; the rest of
//! the list stays usable. Unknown members of the list and of a statement are ignored.

use crate::list_entry::read_entries;
pub use crate::list_entry::{release_statement, sign_release};
use crate::{
    list_compat::check_release_identities, rotation::read_rotations, tarball::decode_tarballs,
    verify_detached_index_signature, verify_index_envelope, verify_revocation,
    SignedAppKeyRotation, VerifyingKey, LIST_CHANNELS, MAX_LIST_BYTES,
};
use lastdb_cloud_api::decode::Readable;
use lastdb_cloud_api::registry::{
    KeyRotationRecord, ReleaseListEntry, MAX_LIST_APPS, MAX_LIST_RELEASES,
};
pub use lastdb_cloud_api::registry::{RegistryTarballMeta, SignedAppRevocation, LIST_KIND};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

/// One verified app release: its signed statement with the list's unsigned row data.
pub use lastdb_cloud_api::registry::VerifiedListEntry as ListEntry;

/// A verified signed app list: every entry, rotation, revocation and tarball in it verified.
/// It serializes as [`lastdb_cloud_api::registry::VerifiedInterfaceList`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct InterfaceList {
    /// The channel the list is for (`stable` or `next`).
    pub channel: String,
    /// The app API version the list is for.
    pub api_version: u32,
    /// When the registry signed the list (RFC 3339).
    pub generated_at: String,
    /// After this time (RFC 3339) a reader refuses the list.
    pub expires_at: String,
    /// The environment that signed the list (`prod` or `dev`).
    pub environment: String,
    /// The list's sequence number; it never goes down.
    pub seq: u64,
    /// The current release of each listed app.
    pub apps: Vec<ListEntry>,
    /// Earlier releases of the listed apps.
    pub releases: Vec<ListEntry>,
    /// Verified source tarballs, keyed `<app_id>@<sha>`.
    pub tarballs: BTreeMap<String, RegistryTarballMeta>,
    /// Verified revocations.
    pub revocations: Vec<SignedAppRevocation>,
    /// Verified key rotations.
    pub key_rotations: Vec<SignedAppKeyRotation>,
}

/// A verified list and how many of its members this build skipped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedInterfaceList {
    /// The verified list, without the skipped members.
    pub list: InterfaceList,
    /// Entries, rotations and tarballs that did not verify or parse, and were left out.
    pub skipped: usize,
}

/// A [`lastdb_cloud_api::registry::VersionedInterfaceListDoc`] read member by member: a
/// member this build cannot read is skipped, not a reason to refuse the list. Revocations stay
/// whole: a list whose revocation this build cannot read is refused, so no revoked release is
/// installed for want of reading its revocation.
#[derive(Deserialize)]
struct ListDocMembers {
    kind: String,
    channel: String,
    api_version: u32,
    generated_at: String,
    expires_at: String,
    environment: String,
    seq: u64,
    apps: Vec<Readable<ReleaseListEntry>>,
    #[serde(default)]
    releases: Vec<Readable<ReleaseListEntry>>,
    #[serde(default)]
    tarballs: BTreeMap<String, Readable<RegistryTarballMeta>>,
    #[serde(default)]
    revocations: Vec<SignedAppRevocation>,
    #[serde(default)]
    key_rotations: Vec<Readable<KeyRotationRecord>>,
}

/// Authenticate exact list bytes against a detached signature, then read the list.
pub fn load_interface_list_detailed(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    verify_detached_index_signature(bytes, signature_bytes, trust, LIST_KIND, MAX_LIST_BYTES)?;
    parse_and_validate_list(bytes, channel, api_version)
}

fn parse_and_validate_list(
    bytes: &[u8],
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    let doc: ListDocMembers =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid registry list: {e}"))?;
    validate_and_decode_list(doc, channel, api_version)
}

/// Authenticate an atomic `{ payload, signature }` list object, then read the list.
pub fn load_interface_list_bundle(
    envelope_bytes: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    load_interface_list_bundle_with_bytes(envelope_bytes, trust, channel, api_version)
        .map(|(list, _)| list)
}

/// Authenticate an atomic `{ payload, signature }` list object, read the list, and return it
/// with the verified payload bytes.
pub fn load_interface_list_bundle_with_bytes(
    envelope_bytes: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    api_version: u32,
) -> Result<(InterfaceList, Vec<u8>), String> {
    let bytes = verify_index_envelope(envelope_bytes, trust, LIST_KIND, MAX_LIST_BYTES)?;
    let list = parse_and_validate_list(&bytes, channel, api_version)?.list;
    Ok((list, bytes))
}

/// Authenticate exact list bytes against a detached signature, then read the list.
pub fn load_interface_list(
    bytes: &[u8],
    signature_bytes: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    api_version: u32,
) -> Result<InterfaceList, String> {
    load_interface_list_detailed(bytes, signature_bytes, trust, channel, api_version)
        .map(|loaded| loaded.list)
}

fn validate_and_decode_list(
    doc: ListDocMembers,
    channel: &str,
    api_version: u32,
) -> Result<LoadedInterfaceList, String> {
    if doc.kind != LIST_KIND
        || doc.channel != channel
        || doc.api_version != api_version
        || api_version == 0
    {
        return Err(
            "registry list does not match the requested channel and app API version".into(),
        );
    }
    if doc.environment != "prod" && doc.environment != "dev" {
        return Err("registry list names an unrecognized environment".into());
    }
    if !crate::tarball::valid_rfc3339(&doc.expires_at)
        || !crate::tarball::valid_rfc3339(&doc.generated_at)
    {
        return Err("registry list has an invalid generated_at or expires_at".into());
    }
    if doc.apps.len() > MAX_LIST_APPS || doc.releases.len() > MAX_LIST_RELEASES {
        return Err(format!(
            "registry list exceeds {MAX_LIST_APPS} apps or {MAX_LIST_RELEASES} releases"
        ));
    }
    let mut skipped = 0;
    let key_rotations = read_rotations(doc.key_rotations, &mut skipped)?;
    for revocation in &doc.revocations {
        verify_revocation(revocation, channel, api_version)?;
    }
    let mut apps = Vec::with_capacity(doc.apps.len());
    let mut seen_apps = HashSet::new();
    for entry in read_entries(doc.apps, channel, api_version, &mut skipped) {
        if seen_apps.insert(entry.app_id.clone()) {
            apps.push(entry);
        } else {
            skipped += 1;
        }
    }
    let mut releases = Vec::with_capacity(doc.releases.len());
    let mut seen_releases = HashSet::new();
    for entry in read_entries(doc.releases, channel, api_version, &mut skipped) {
        if seen_apps.contains(&entry.app_id)
            && seen_releases.insert((entry.app_id.clone(), entry.app_version.clone()))
        {
            releases.push(entry);
        } else {
            skipped += 1;
        }
    }
    check_release_identities(&apps, &releases)?;
    let mut tarballs = BTreeMap::new();
    for (key, meta) in doc.tarballs {
        match meta {
            Readable::Read(meta) => {
                tarballs.insert(key, meta);
            }
            Readable::Unreadable => skipped += 1,
        }
    }
    let tarballs = decode_tarballs(&tarballs, &apps, &releases, &mut skipped);
    Ok(LoadedInterfaceList {
        list: InterfaceList {
            channel: doc.channel,
            api_version: doc.api_version,
            generated_at: doc.generated_at,
            expires_at: doc.expires_at,
            environment: doc.environment,
            seq: doc.seq,
            apps,
            releases,
            tarballs,
            revocations: doc.revocations,
            key_rotations,
        },
        skipped,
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

/// Largest dependency declaration accepted by a publisher or reader.
pub const MAX_DEPENDENCIES: usize = 256;
