//! Fetch and verify the signed public registry rank file, then join listed app
//! schemas for catalog advice. Rank bytes are authenticated with the pinned
//! registry list key. There is no unverified or cached fallback.

use super::registry_schemas::{extract_verified_app_schemas, ranked_app_ids};
pub(crate) use super::registry_schemas::{prepare_definition, RegistrySnapshot};
use crate::app_registry_index::{self as registry, ABSENT};
use app_identity_crypto::{
    github_repo, verifying_key_from_base64, InterfaceList, VerifyingKey, LIST_CHANNELS,
    MAX_SIGNED_INDEX_BYTES,
};
use lastdb_api::local::AppManifest;
use lastdb_node::profile::endpoints::{
    registry_index_url_for, registry_list_keys_for, Environment,
};
use schema_service_core::ranking::{rank_bundle_path, RankDocument};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const MAX_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;

enum FetchOutcome {
    Bytes(Vec<u8>),
    Absent(String),
}

pub(crate) struct RegistryClient {
    pub(super) environment: Environment,
    pub(super) channel: String,
    local_index: Option<String>,
}

impl RegistryClient {
    pub(crate) fn new(environment: Environment, channel: &str) -> Result<Self, String> {
        if !LIST_CHANNELS.contains(&channel) {
            return Err(format!("unsupported channel {channel}"));
        }
        // Only DEV accepts a local signed catalogue. Both files share a channel
        // directory. Use the DEV profile's pinned keys for every verification.
        let local_index = match environment {
            Environment::Dev => std::env::var("LASTDB_REGISTRY_INDEX")
                .ok()
                .filter(|path| Path::new(path).is_absolute()),
            Environment::Prod => None,
        };
        Ok(Self {
            local_index,
            environment,
            channel: channel.to_owned(),
        })
    }

    /// Fetch and verify `{channel}/api/{APP_API_VERSION}/rank.signed.json`.
    pub(crate) fn load_rank(&self) -> Result<RankDocument, String> {
        let trust = self.trust_keys()?;
        let base = self.tree_base(lastdb_cloud_api::registry::rank_base_path())?;
        let bundle_url = format!(
            "{base}/{}",
            rank_bundle_path(&self.channel, lastdb_api::APP_API_VERSION)
        );
        let envelope_bytes = self.fetch_bytes(&bundle_url, MAX_SIGNED_INDEX_BYTES as u64)?;
        RankDocument::load_bundle(
            &envelope_bytes,
            &trust,
            &self.channel,
            self.environment.as_str(),
            lastdb_api::APP_API_VERSION,
        )
        .and_then(|rank| {
            let expires_at = chrono::DateTime::parse_from_rfc3339(&rank.expires_at)
                .map_err(|_| "registry rank has an invalid expires_at".to_owned())?;
            if chrono::Utc::now() > expires_at.with_timezone(&chrono::Utc) {
                return Err(format!("registry rank expired at {}", rank.expires_at));
            }
            Ok(rank)
        })
        .map_err(|error| {
            format!(
                "registry rank for {}/{} could not be verified: {error}",
                self.environment.as_str(),
                self.channel
            )
        })
    }

    /// Load the verified rank and, when it names schemas, the matching listed
    /// app manifests verified against signed `definition_hash` digests.
    pub(crate) fn load_snapshot(&self) -> Result<RegistrySnapshot, String> {
        let rank = self.load_rank()?;
        if rank.schemas.is_empty() {
            return Ok(RegistrySnapshot {
                rank,
                definitions: Vec::new(),
                meta: Vec::new(),
            });
        }
        let list = self.load_list()?;
        let needed = ranked_app_ids(&rank);
        let mut definitions = Vec::new();
        let mut meta = Vec::new();
        let mut skipped_apps = BTreeSet::new();
        for entry in &list.apps {
            if !needed.contains(entry.app_id.as_str()) {
                continue;
            }
            let fetched = match self.fetch_entry_manifest(entry, &list) {
                Ok(Some(manifest)) => extract_verified_app_schemas(entry, &manifest, &rank),
                Ok(None) => {
                    skipped_apps.insert(entry.app_id.as_str());
                    continue;
                }
                Err(err) => Err(err),
            };
            match fetched {
                Ok(rows) => {
                    for (prepared, row_meta) in rows {
                        meta.push(row_meta);
                        definitions.push(prepared);
                    }
                }
                Err(err) => {
                    eprintln!(
                        "warning: skipping catalog schemas for {}: {err}",
                        entry.app_id
                    );
                    skipped_apps.insert(entry.app_id.as_str());
                }
            }
        }
        let loaded: BTreeSet<_> = meta.iter().map(|row| row.schema_name.as_str()).collect();
        for row in &rank.schemas {
            let skipped = row
                .apps
                .iter()
                .any(|app| skipped_apps.contains(app.as_str()))
                || row
                    .name
                    .split_once('/')
                    .is_some_and(|(owner, _)| skipped_apps.contains(owner));
            if !loaded.contains(row.name.as_str()) && !skipped {
                return Err(format!(
                    "ranked schema {} has no matching listed definition",
                    row.name
                ));
            }
        }
        Ok(RegistrySnapshot {
            rank,
            definitions,
            meta,
        })
    }

    fn missing_config(&self, what: &str) -> String {
        lastdb_node::profile::endpoints::dev_setting_not_configured(self.environment, what)
    }

    pub(super) fn trust_keys(&self) -> Result<Vec<VerifyingKey>, String> {
        let raw_keys = registry_list_keys_for(self.environment);
        if raw_keys.is_empty() {
            return Err(self.missing_config("registry list keys"));
        }
        raw_keys
            .iter()
            .map(|raw| {
                verifying_key_from_base64(raw)
                    .map_err(|error| format!("pinned registry list key is invalid: {error}"))
            })
            .collect()
    }

    fn index_base(&self) -> Result<String, String> {
        if let Some(directory) = &self.local_index {
            return Ok(directory.clone());
        }
        let index = registry_index_url_for(self.environment).trim_end_matches('/');
        if index.is_empty() {
            return Err(self.missing_config("registry index URL"));
        }
        if !index.starts_with("https://") {
            return Err(format!("registry index URL must use HTTPS: {index}"));
        }
        Ok(index.to_owned())
    }

    /// The base of a sibling signed tree (`tree` is its path from the registry origin). A local
    /// DEV catalogue keeps every tree in one directory.
    pub(super) fn tree_base(&self, tree: &str) -> Result<String, String> {
        let index = self.index_base()?;
        if self.local_index.is_some() {
            return Ok(index);
        }
        let Some(root) = index.strip_suffix(lastdb_cloud_api::registry::list_base_path()) else {
            return Err(format!("invalid registry list endpoint: {index}"));
        };
        Ok(format!("{root}{tree}"))
    }

    /// Fetch and verify `{channel}/api/{APP_API_VERSION}/releases.signed.json`.
    pub(crate) fn load_list(&self) -> Result<InterfaceList, String> {
        self.load_list_with_descriptions().map(|(list, _)| list)
    }

    /// Fetch and verify the channel list along with per-app `description` metadata,
    /// filtering out entries covered by verified revocations.
    pub(crate) fn load_list_with_descriptions(
        &self,
    ) -> Result<(InterfaceList, BTreeMap<String, String>), String> {
        let (trust, base) = (self.trust_keys()?, self.index_base()?);
        let api = lastdb_api::APP_API_VERSION;
        let bundle_url = format!(
            "{base}/{}",
            lastdb_cloud_api::registry::release_bundle_path(&self.channel, api)
        );
        let envelope_bytes = self.fetch_bytes(&bundle_url, MAX_SIGNED_INDEX_BYTES as u64)?;
        let (mut list, _) = app_identity_crypto::load_interface_list_bundle_with_bytes(
            &envelope_bytes,
            &trust,
            &self.channel,
            api,
        )
        .map_err(|e| self.list_verify_error(&e))?;
        if list.environment != self.environment.as_str() {
            return Err(format!(
                "registry list for {}/{} belongs to environment {}",
                self.environment.as_str(),
                self.channel,
                list.environment
            ));
        }
        let revocations = list.revocations.clone();
        let rotations = list.key_rotations.clone();
        let revoked_tarballs: BTreeSet<String> = list
            .tarballs
            .iter()
            .filter(|(key, meta)| {
                key.split_once('@').is_some_and(|(app_id, _)| {
                    registry::is_tarball_revoked_with_rotations(
                        app_id,
                        meta,
                        &revocations,
                        &rotations,
                    )
                })
            })
            .map(|(key, _)| key.clone())
            .collect();
        list.tarballs
            .retain(|key, _| !revoked_tarballs.contains(key));
        list.apps.retain(|entry| {
            !registry::is_entry_revoked_with_rotations(entry, &revocations, &rotations)
                && !revoked_tarballs
                    .contains(&app_identity_crypto::tarball_key(&entry.app_id, &entry.sha))
        });
        list.releases.retain(|entry| {
            !registry::is_entry_revoked_with_rotations(entry, &revocations, &rotations)
                && !revoked_tarballs
                    .contains(&app_identity_crypto::tarball_key(&entry.app_id, &entry.sha))
        });
        let descriptions = list
            .apps
            .iter()
            .filter_map(|entry| Some((entry.app_id.clone(), entry.description.clone()?)))
            .collect();
        Ok((list, descriptions))
    }

    fn list_verify_error(&self, error: &str) -> String {
        format!(
            "registry list for {}/{} could not be verified: {error}",
            self.environment.as_str(),
            self.channel
        )
    }

    fn fetch_entry_manifest(
        &self,
        entry: &app_identity_crypto::ListEntry,
        list: &InterfaceList,
    ) -> Result<Option<AppManifest>, String> {
        let key = app_identity_crypto::tarball_key(&entry.app_id, &entry.sha);
        if let Some(meta) = list.tarballs.get(&key) {
            if registry::is_tarball_revoked_with_rotations(
                &entry.app_id,
                meta,
                &list.revocations,
                &list.key_rotations,
            ) {
                return Ok(None);
            }
            if let Some(manifest) = self.fetch_manifest_from_tarball(entry, meta)? {
                return Ok(Some(manifest));
            }
        }
        if self.local_index.is_some() {
            return Err("local catalogue requires the listed source archive".into());
        }
        if entry.audience.as_deref() == Some("private") {
            return Ok(None);
        }
        self.fetch_raw_github_manifest(entry)
    }

    fn fetch_manifest_from_tarball(
        &self,
        entry: &app_identity_crypto::ListEntry,
        meta: &app_identity_crypto::RegistryTarballMeta,
    ) -> Result<Option<AppManifest>, String> {
        let base = self.index_base()?;
        let url = format!("{base}/tarballs/{}/{}.tar.gz", entry.app_id, entry.sha);
        match self.fetch_outcome(&url, meta.size)? {
            FetchOutcome::Bytes(bytes) => super::tarball_manifest::extract_manifest(
                &bytes,
                meta.size,
                &meta.sha256,
                MAX_MANIFEST_BYTES as usize,
            )
            .map(Some),
            FetchOutcome::Absent(_) => Ok(None),
        }
    }

    fn fetch_raw_github_manifest(
        &self,
        entry: &app_identity_crypto::ListEntry,
    ) -> Result<Option<AppManifest>, String> {
        let (owner, repo) = github_repo(&entry.source).ok_or_else(|| {
            format!(
                "listed app {} has a source that is not a public GitHub repository",
                entry.app_id
            )
        })?;
        let url = format!(
            "https://raw.githubusercontent.com/{owner}/{repo}/{}/lastdb-app.json",
            entry.sha
        );
        match self.fetch_outcome(&url, MAX_MANIFEST_BYTES)? {
            FetchOutcome::Bytes(bytes) => {
                crate::app_registry_index::managed_manifest::parse_manifest(&bytes)
                    .map(Some)
                    .map_err(|error| {
                        format!(
                            "listed app {} manifest at {}: {error}",
                            entry.app_id, entry.sha
                        )
                    })
            }
            FetchOutcome::Absent(_) => Ok(None),
        }
    }

    pub(super) fn fetch_bytes(&self, url: &str, limit: u64) -> Result<Vec<u8>, String> {
        match self.fetch_outcome(url, limit)? {
            FetchOutcome::Bytes(bytes) => Ok(bytes),
            FetchOutcome::Absent(error) => {
                Err(format!("could not fetch {url}: HTTP absent ({error})"))
            }
        }
    }

    fn fetch_outcome(&self, url: &str, limit: u64) -> Result<FetchOutcome, String> {
        if self.local_index.is_some() {
            let cap = usize::try_from(limit).map_err(|_| "registry object limit too large")?;
            return lastdb_node::profile::private_fs::read_file_limited(Path::new(url), cap, false)
                .map_err(|error| format!("could not read {url}: {error}"))?
                .map(FetchOutcome::Bytes)
                .ok_or_else(|| format!("missing local registry object {url}"));
        }
        let client = registry::registry_http_client()?;
        let result = crate::block_on(
            "registry fetch",
            registry::fetch_url_capped(client, url, url, limit),
        );
        match result {
            Ok(bytes) => Ok(FetchOutcome::Bytes(bytes)),
            Err(error) if error.starts_with(ABSENT) => Ok(FetchOutcome::Absent(error)),
            Err(error) => Err(format!("could not fetch {url}: {error}")),
        }
    }
}

pub(crate) fn parse_environment(raw: &str) -> Result<Environment, String> {
    Environment::try_from_str(raw).map_err(|_| "--env must be dev or prod".to_owned())
}

pub(crate) fn resolve_environment(flag: Option<&str>) -> Result<Environment, String> {
    if let Some(raw) = flag {
        return parse_environment(raw);
    }
    if let Ok(raw) = std::env::var("LASTDB_ENV") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return parse_environment(trimmed);
        }
    }
    Ok(Environment::from_env_or_prod())
}
