//! Signed registry interface lists and listing shape checks.

use std::collections::HashSet;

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

/// Largest `dependencies` or `indexers` list a listing or manifest may declare.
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
    /// Required app ids. Install refuses when any named app is missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependencies: Option<Vec<String>>,
    /// Schema-owning apps name indexer apps here. Install grants those indexers
    /// read access to this app's write schemas when both are installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexers: Option<Vec<String>>,
    /// True when this app is an indexer. It may read schemas of owners that
    /// name it in `indexers`, without redeclaring those schemas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexer: Option<bool>,
}

impl ListEntry {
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
        if let Some(true) = self.indexer {
            fields["indexer"] = json!(true);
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
    /// List grammar version. Only `1` is accepted.
    pub list_version: u32,
    /// The channel this list covers.
    pub channel: String,
    /// The app API version this list covers.
    pub api_version: u32,
    /// RFC 3339 UTC time the registry generated the list.
    pub generated_at: String,
    /// Monotonic sequence number. A reader refuses a rollback.
    pub seq: u64,
    /// The listed apps, one entry per app id.
    pub apps: Vec<ListEntry>,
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
        if self.list_version != 1
            || self.channel != channel
            || self.api_version != api_version
            || api_version == 0
        {
            return Err(
                "registry list does not match the requested channel and app API version".into(),
            );
        }
        if self.apps.len() > MAX_LIST_APPS {
            return Err("registry list exceeds 500 apps".into());
        }
        let mut seen = HashSet::new();
        for entry in &self.apps {
            if entry.channel != channel
                || entry.api_version != api_version
                || entry.status != "listed"
                || !valid_app_id(&entry.app_id)
                || !seen.insert(&entry.app_id)
                || !valid_sha(&entry.sha)
                || !valid_source(&entry.source)
                || entry.outbox_format_version == Some(0)
                || entry.publisher_account.is_empty()
                || entry
                    .audience
                    .as_deref()
                    .is_some_and(|v| v != "public" && v != "private")
                || entry.access.as_ref().is_some_and(|a| !a.well_formed())
                || entry
                    .dependencies
                    .as_ref()
                    .is_some_and(|deps| !valid_dependencies(&entry.app_id, deps))
                || entry
                    .indexers
                    .as_ref()
                    .is_some_and(|ids| !valid_dependencies(&entry.app_id, ids))
                || entry.indexer == Some(false)
            {
                return Err("registry list has an invalid or duplicate app entry".into());
            }
            entry.verify()?;
        }
        Ok(())
    }
}

/// Shape check for a listing or manifest `dependencies` or `indexers` array.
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
