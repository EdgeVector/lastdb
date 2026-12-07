//! Fetch and verify the signed public registry rank file, then join listed app
//! schemas for catalog advice. Rank bytes are authenticated with the pinned
//! registry list key. There is no unverified or cached fallback.

use super::registry_schemas::{extract_verified_app_schemas, ranked_app_ids};
pub(crate) use super::registry_schemas::{prepare_definition, RegistrySnapshot};
use crate::app_registry_index::{self as registry, ABSENT};
use app_identity_crypto::{
    github_repo, verifying_key_from_base64, InterfaceList, VerifyingKey, LIST_CHANNELS,
    MAX_LIST_BYTES,
};
use exemem_cloud_api::registry::MAX_SIGNED_INDEX_OBJECT_BYTES;
use lastdb_node::profile::endpoints::{registry_index_url_for, registry_list_key_for, Environment};
use schema_service_core::ranking::{rank_bundle_path, rank_document_path, RankDocument};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const MAX_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;

enum FetchOutcome {
    Bytes(Vec<u8>),
    Absent(String),
}

pub(crate) struct RegistryClient {
    environment: Environment,
    channel: String,
}

impl RegistryClient {
    pub(crate) fn new(environment: Environment, channel: &str) -> Result<Self, String> {
        if !LIST_CHANNELS.contains(&channel) {
            return Err(format!("unsupported channel {channel}"));
        }
        Ok(Self {
            environment,
            channel: channel.to_owned(),
        })
    }

    /// Fetch and verify `{channel}/api/1/rank.signed.json`, falling back to
    /// `{channel}/api/1.json` + `.sig` only when the atomic bundle is absent.
    pub(crate) fn load_rank(&self) -> Result<RankDocument, String> {
        let trust = self.trust_key()?;
        let base = self.rank_base()?;
        let bundle_url = format!("{base}/{}", rank_bundle_path(&self.channel));
        let loaded = match self.fetch_outcome(&bundle_url, MAX_SIGNED_INDEX_OBJECT_BYTES as u64)? {
            FetchOutcome::Bytes(envelope_bytes) => {
                RankDocument::load_bundle(&envelope_bytes, &trust, &self.channel, 1)
            }
            FetchOutcome::Absent(_) => {
                let url = format!("{base}/{}", rank_document_path(&self.channel));
                let (bytes, signature) = self.fetch_signed(&url)?;
                RankDocument::load(&bytes, &signature, &trust, &self.channel, 1)
            }
        };
        loaded.map_err(|error| {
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
            let fetched = match self.fetch_entry_manifest(entry, &list.tarballs) {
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
        format!(
            "{what} for {} is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)",
            self.environment
        )
    }

    fn trust_key(&self) -> Result<VerifyingKey, String> {
        let raw_key = registry_list_key_for(self.environment);
        if raw_key.is_empty() {
            return Err(self.missing_config("registry list key"));
        }
        verifying_key_from_base64(raw_key)
            .map_err(|error| format!("pinned registry list key is invalid: {error}"))
    }

    fn index_base(&self) -> Result<String, String> {
        let index = registry_index_url_for(self.environment).trim_end_matches('/');
        if index.is_empty() {
            return Err(self.missing_config("registry index URL"));
        }
        if !index.starts_with("https://") {
            return Err(format!("registry index URL must use HTTPS: {index}"));
        }
        Ok(index.to_owned())
    }

    fn rank_base(&self) -> Result<String, String> {
        let index = self.index_base()?;
        let Some(root) = index.strip_suffix("/v1/lists") else {
            return Err(format!(
                "registry index URL is not a /v1/lists endpoint: {index}"
            ));
        };
        Ok(format!("{root}/v1/rank"))
    }

    /// Fetch and verify `{channel}/api/1/releases.signed.json`, falling back to
    /// `{channel}/api/1.json` + `.sig` only when the atomic v2 bundle is absent.
    pub(crate) fn load_list(&self) -> Result<InterfaceList, String> {
        self.load_list_with_descriptions().map(|(list, _)| list)
    }

    /// Fetch and verify the channel list along with per-app `description` metadata,
    /// filtering out entries covered by verified revocations.
    pub(crate) fn load_list_with_descriptions(
        &self,
    ) -> Result<(InterfaceList, BTreeMap<String, String>), String> {
        let (trust, base) = (self.trust_key()?, self.index_base()?);
        let bundle_url = format!("{base}/{}/api/1/releases.signed.json", self.channel);
        let (mut list, raw_bytes) =
            match self.fetch_outcome(&bundle_url, MAX_SIGNED_INDEX_OBJECT_BYTES as u64)? {
                FetchOutcome::Bytes(envelope_bytes) => {
                    let list = app_identity_crypto::load_interface_list_bundle(
                        &envelope_bytes,
                        &trust,
                        &self.channel,
                        1,
                    )
                    .map_err(|e| self.list_verify_error(&e))?;
                    let (bytes, _) = app_identity_crypto::decode_signed_bundle(&envelope_bytes)
                        .map_err(|e| self.list_verify_error(&e))?;
                    (list, bytes)
                }
                FetchOutcome::Absent(_) => {
                    let url = format!("{base}/{}/api/1.json", self.channel);
                    let (bytes, signature) = self.fetch_signed(&url)?;
                    let list = app_identity_crypto::load_interface_list(
                        &bytes,
                        &signature,
                        &trust,
                        &self.channel,
                        1,
                    )
                    .map_err(|e| self.list_verify_error(&e))?;
                    (list, bytes)
                }
            };
        if let Some(env) = list
            .environment
            .as_deref()
            .filter(|env| *env != self.environment.as_str())
        {
            return Err(format!(
                "registry list for {}/{} belongs to environment {env}",
                self.environment.as_str(),
                self.channel
            ));
        }
        let revocations = list.revocations.clone();
        let rotations = list.key_rotations.clone();
        list.apps.retain(|entry| {
            !registry::is_entry_revoked_with_rotations(entry, &revocations, &rotations)
        });
        list.releases.retain(|entry| {
            !registry::is_entry_revoked_with_rotations(entry, &revocations, &rotations)
        });
        Ok((list, super::search::extract_descriptions(&raw_bytes)))
    }

    fn list_verify_error(&self, error: &str) -> String {
        format!(
            "registry list for {}/{} could not be verified: {error}",
            self.environment.as_str(),
            self.channel
        )
    }

    fn fetch_signed(&self, url: &str) -> Result<(Vec<u8>, Vec<u8>), String> {
        let bytes = self.fetch_bytes(url, MAX_LIST_BYTES as u64)?;
        let signature = self.fetch_bytes(&format!("{url}.sig"), MAX_LIST_BYTES as u64)?;
        Ok((bytes, signature))
    }

    fn fetch_entry_manifest(
        &self,
        entry: &app_identity_crypto::ListEntry,
        tarballs: &BTreeMap<String, app_identity_crypto::RegistryTarballMeta>,
    ) -> Result<Option<Value>, String> {
        let key = app_identity_crypto::tarball_key(&entry.app_id, &entry.sha);
        if let Some(meta) = tarballs.get(&key) {
            if let Some(manifest) = self.fetch_manifest_from_tarball(entry, meta)? {
                return Ok(Some(manifest));
            }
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
    ) -> Result<Option<Value>, String> {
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
    ) -> Result<Option<Value>, String> {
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
                serde_json::from_slice(&bytes).map(Some).map_err(|error| {
                    format!(
                        "listed app {} manifest at {} is not JSON: {error}",
                        entry.app_id, entry.sha
                    )
                })
            }
            FetchOutcome::Absent(_) => Ok(None),
        }
    }

    fn fetch_bytes(&self, url: &str, limit: u64) -> Result<Vec<u8>, String> {
        match self.fetch_outcome(url, limit)? {
            FetchOutcome::Bytes(bytes) => Ok(bytes),
            FetchOutcome::Absent(error) => {
                Err(format!("could not fetch {url}: HTTP absent ({error})"))
            }
        }
    }

    fn fetch_outcome(&self, url: &str, limit: u64) -> Result<FetchOutcome, String> {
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
