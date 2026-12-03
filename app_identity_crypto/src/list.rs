//! Signed registry interface lists and listing shape checks.

use std::collections::{BTreeMap, HashSet};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::access::Access;
use crate::{
    canonicalize, verify, verify_signed_bytes, IndexSignature, VerifyingKey, LIST_CHANNELS,
    MAX_LIST_BYTES, SIGNATURE_LEN,
};

const MAX_LIST_APPS: usize = 500;

/// Largest `dependencies` list a listing or manifest may declare.
pub const MAX_DEPENDENCIES: usize = 256;

/// One publisher's signed statement. The registry adds the owner and listing state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListEntry {
    /// The app id: a lowercase path segment, see [`valid_app_id`].
    pub app_id: String,
    /// The channel this entry is listed on.
    pub channel: String,
    /// The publisher's version label for this app commit.
    pub app_version: String,
    /// Public GitHub checkout URL, see [`valid_source`].
    pub source: String,
    /// Full lowercase git commit of the app source.
    pub sha: String,
    /// The app API version this entry is filed under.
    pub api_version: u32,
    /// The node build the publisher proved this commit with.
    pub lastdb_build: String,
    /// The outbox format version the app reads, when it reads the outbox.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outbox_format_version: Option<u32>,
    /// The registry account that owns this app id.
    pub publisher_account: String,
    /// Base64 Ed25519 public key of the publisher.
    pub publisher_key: String,
    /// Base64 Ed25519 signature over the entry's canonical signed fields.
    pub publisher_sig: String,
    /// Listing state. A valid list carries only `listed` entries.
    pub status: String,
    /// RFC 3339 UTC time of the publish.
    pub published_at: String,
    /// `public` (the default when absent) or `private`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    /// The LastDB access the app declares. Absent when the listing declares none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<Access>,
    /// App ids this listing depends on. Absent on older listings that predate the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<crate::Dependencies>,
    /// Indexer app ids explicitly selected by the publisher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    /// Whether the publisher declares this app to be an indexer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}

impl ListEntry {
    /// Validated npm requirements. Historical names mean presence, with no minimum version.
    pub fn dependency_requirements(&self) -> Result<BTreeMap<String, String>, String> {
        self.dependencies.as_ref().map_or_else(
            || Ok(BTreeMap::new()),
            |deps| deps.requirements(&self.app_id),
        )
    }

    fn signed_fields(&self) -> Value {
        let mut fields = json!({
            "app_id": self.app_id, "channel": self.channel, "app_version": self.app_version,
            "source": self.source, "sha": self.sha, "api_version": self.api_version,
            "lastdb_build": self.lastdb_build,
        });
        if let Some(version) = self.outbox_format_version {
            fields["outbox_format_version"] = json!(version);
        }
        if let Some(audience) = &self.audience {
            fields["audience"] = json!(audience);
        }
        if let Some(access) = &self.access {
            fields["access"] = json!(access);
        }
        if let Some(dependencies) = &self.dependencies {
            fields["dependencies"] = json!(dependencies);
        }
        if let Some(indexers) = &self.indexers {
            fields["indexers"] = json!(indexers);
        }
        if let Some(indexer) = self.indexer {
            fields["indexer"] = json!(indexer);
        }
        fields
    }

    fn verify(&self) -> Result<(), String> {
        let key = crate::verifying_key_from_base64(&self.publisher_key)
            .map_err(|e| format!("invalid publisher key for {}: {e}", self.app_id))?;
        let raw = BASE64
            .decode(&self.publisher_sig)
            .map_err(|e| e.to_string())?;
        let signature: [u8; SIGNATURE_LEN] = raw
            .try_into()
            .map_err(|_| "publisher signature must be 64 bytes")?;
        let bytes = canonicalize(&self.signed_fields()).map_err(|e| e.to_string())?;
        verify(&key, &signature, &bytes)
            .map_err(|_| format!("publisher signature does not verify for {}", self.app_id))
    }
}

/// The only install input for one channel and app API version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InterfaceList {
    /// Grammar version: 1 is the historical latest list; 2 includes versioned releases.
    pub list_version: u32,
    /// The channel this list covers.
    pub channel: String,
    /// The app API version this list covers.
    pub api_version: u32,
    /// RFC 3339 UTC time the registry generated the list.
    pub generated_at: String,
    /// Optional RFC 3339 UTC expiry bound for freshness verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    /// Optional environment binding (`prod` or `dev`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    /// Monotonic sequence number. A reader refuses a rollback.
    pub seq: u64,
    /// The listed apps, one entry per app id.
    pub apps: Vec<ListEntry>,
    /// Currently eligible signed release history, present only in grammar version 2.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub releases: Vec<ListEntry>,
}

impl InterfaceList {
    /// Authenticate the exact bytes before interpreting any listing.
    pub fn load(
        bytes: &[u8],
        signature_bytes: &[u8],
        trust: &VerifyingKey,
        channel: &str,
        api_version: u32,
    ) -> Result<Self, String> {
        if bytes.len() > MAX_LIST_BYTES {
            return Err("registry list exceeds 2 MiB".into());
        }
        let signature: IndexSignature =
            serde_json::from_slice(signature_bytes).map_err(|e| e.to_string())?;
        verify_signed_bytes(trust, bytes, &signature)?;
        let list: Self =
            serde_json::from_slice(bytes).map_err(|e| format!("invalid registry list: {e}"))?;
        list.validate(channel, api_version)?;
        Ok(list)
    }

    fn validate(&self, channel: &str, api_version: u32) -> Result<(), String> {
        if !matches!(self.list_version, 1 | 2)
            || self.channel != channel
            || self.api_version != api_version
            || api_version == 0
        {
            return Err(
                "registry list does not match the requested channel and app API version".into(),
            );
        }
        if self
            .environment
            .as_deref()
            .is_some_and(|env| env != "prod" && env != "dev")
        {
            return Err("registry list names an unrecognized environment".into());
        }
        if self.apps.len() > MAX_LIST_APPS || self.releases.len() > 4096 {
            return Err("registry list exceeds 500 apps".into());
        }
        if self.list_version == 1 && !self.releases.is_empty() {
            return Err("release history requires registry list version 2".into());
        }
        let mut seen = HashSet::new();
        for entry in &self.apps {
            if !seen.insert(&entry.app_id) {
                return Err("registry list has an invalid or duplicate app entry".into());
            }
            self.validate_entry(entry, channel, api_version)?;
        }
        let mut releases = HashSet::new();
        let mut identities = BTreeMap::new();
        for entry in self.apps.iter().chain(&self.releases) {
            if !seen.contains(&entry.app_id) {
                return Err("release history names an unlisted app".into());
            }
            self.validate_entry(entry, channel, api_version)?;
            if entry
                .dependencies
                .as_ref()
                .is_some_and(crate::Dependencies::is_versioned)
            {
                let key = (&entry.app_id, &entry.app_version);
                let identity = (&entry.source, &entry.sha, &entry.publisher_key);
                if identities
                    .insert(key, identity)
                    .is_some_and(|old| old != identity)
                {
                    return Err(
                        "one app version names different source or publisher identities".into(),
                    );
                }
            }
        }
        for entry in &self.releases {
            if !releases.insert((&entry.app_id, &entry.app_version)) {
                return Err("registry release history contains duplicate versions".into());
            }
        }
        Ok(())
    }

    fn validate_entry(&self, entry: &ListEntry, channel: &str, api: u32) -> Result<(), String> {
        if entry.channel != channel
            || entry.api_version != api
            || entry.status != "listed"
            || !valid_app_id(&entry.app_id)
            || !valid_sha(&entry.sha)
            || !valid_source(&entry.source)
            || entry.outbox_format_version == Some(0)
            || entry.publisher_account.is_empty()
            || entry
                .audience
                .as_deref()
                .is_some_and(|v| v != "public" && v != "private")
            || entry.access.as_ref().is_some_and(|a| !a.well_formed())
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
        if self.list_version == 1
            && entry
                .dependencies
                .as_ref()
                .is_some_and(crate::Dependencies::is_versioned)
        {
            return Err("versioned dependencies require registry list version 2".into());
        }
        entry.verify()
    }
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
