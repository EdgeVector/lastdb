//! Fetch and verify the signed public registry rank file, then join listed app
//! schemas for catalog advice. Rank bytes are authenticated with the pinned
//! registry list key. There is no unverified or cached fallback.

use crate::app_registry_index::{self as registry, ABSENT};
use app_identity_crypto::{
    github_repo, verifying_key_from_base64, InterfaceList, VerifyingKey, LIST_CHANNELS,
    MAX_LIST_BYTES,
};
use exemem_cloud_api::registry::MAX_SIGNED_INDEX_OBJECT_BYTES;
use lastdb_node::profile::endpoints::{registry_index_url_for, registry_list_key_for, Environment};
use schema_service_core::advice::CatalogSchema;
use schema_service_core::ranking::{rank_bundle_path, rank_document_path, RankDocument};
use schema_types::{expand_manifest_schema, DeclarativeSchemaDefinition};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const MAX_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;

enum FetchOutcome {
    Bytes(Vec<u8>),
    Absent(String),
}

/// Verified rank document plus owned schema definitions for catalog advice.
pub(crate) struct RegistrySnapshot {
    pub(crate) rank: RankDocument,
    definitions: Vec<DeclarativeSchemaDefinition>,
    meta: Vec<CatalogMeta>,
}

struct CatalogMeta {
    app_id: String,
    source: String,
    sha: String,
    channel: String,
    api_version: u32,
    schema_name: String,
}

impl RegistrySnapshot {
    /// Catalog rows with rank evidence attached by schema name.
    pub(crate) fn catalog(&self) -> Vec<CatalogSchema<'_>> {
        let by_name = self.rank.schemas_by_name();
        self.definitions
            .iter()
            .zip(self.meta.iter())
            .map(|(definition, meta)| CatalogSchema {
                definition,
                app_id: meta.app_id.as_str(),
                source: meta.source.as_str(),
                sha: meta.sha.as_str(),
                channel: meta.channel.as_str(),
                api_version: meta.api_version,
                rank: by_name.get(meta.schema_name.as_str()).copied(),
            })
            .collect()
    }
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
    /// app manifests for `add_catalog_examples`.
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
            match self.load_app_schemas(entry, &rank) {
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

    fn load_app_schemas(
        &self,
        entry: &app_identity_crypto::ListEntry,
        rank: &RankDocument,
    ) -> Result<Vec<(DeclarativeSchemaDefinition, CatalogMeta)>, String> {
        let manifest = self.fetch_manifest(entry)?;
        let schemas = manifest
            .get("schemas")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                format!(
                    "listed app {} at {} has no schemas array",
                    entry.app_id, entry.sha
                )
            })?;
        let mut rows = Vec::new();
        for schema in schemas {
            let prepared = prepare_definition(&entry.app_id, schema).map_err(|error| {
                format!(
                    "listed app {} schema could not be prepared: {error}",
                    entry.app_id
                )
            })?;
            if rank.schema(&prepared.name).is_none() {
                continue;
            }
            let row_meta = CatalogMeta {
                app_id: entry.app_id.clone(),
                source: entry.source.clone(),
                sha: entry.sha.clone(),
                channel: entry.channel.clone(),
                api_version: entry.api_version,
                schema_name: prepared.name.clone(),
            };
            rows.push((prepared, row_meta));
        }
        Ok(rows)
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

    /// Fetch and verify the channel list along with per-app `description` metadata.
    pub(crate) fn load_list_with_descriptions(
        &self,
    ) -> Result<(InterfaceList, BTreeMap<String, String>), String> {
        let (trust, base) = (self.trust_key()?, self.index_base()?);
        let bundle_url = format!("{base}/{}/api/1/releases.signed.json", self.channel);
        let (list, raw_bytes) =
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

    fn fetch_manifest(&self, entry: &app_identity_crypto::ListEntry) -> Result<Value, String> {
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
        let bytes = self.fetch_bytes(&url, MAX_MANIFEST_BYTES)?;
        serde_json::from_slice(&bytes).map_err(|error| {
            format!(
                "listed app {} manifest at {} is not JSON: {error}",
                entry.app_id, entry.sha
            )
        })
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

fn ranked_app_ids(rank: &RankDocument) -> BTreeSet<&str> {
    let mut apps = BTreeSet::new();
    for schema in &rank.schemas {
        for app in &schema.apps {
            apps.insert(app.as_str());
        }
        if let Some((owner, _)) = schema.name.split_once('/') {
            apps.insert(owner);
        }
    }
    apps
}

pub(super) fn prepare_definition(
    app_id: &str,
    entry: &Value,
) -> Result<DeclarativeSchemaDefinition, String> {
    let mut raw = entry.clone();
    if let Some(object) = raw.as_object_mut() {
        object.remove("retention");
    }
    expand_manifest_schema(&mut raw)?;
    let mut schema: DeclarativeSchemaDefinition = serde_json::from_value(raw)
        .map_err(|error| format!("not a schema declaration: {error}"))?;
    // Same namespace rule as `normalize_app_manifest_schema` (publish/install):
    // an explicit `owner/Name` keeps that owner; a bare name is owned by the
    // listing app. Catalog advice uses `schema_types`, so call that rule here
    // instead of the fold_db helper of the same name.
    let namespace = match schema.name.trim().split_once('/') {
        Some((namespace, _)) => namespace.to_owned(),
        None => app_id.to_owned(),
    };
    schema.normalize_owned_declaration("app_id", &namespace)?;
    Ok(schema)
}

pub(crate) fn parse_environment(raw: &str) -> Result<Environment, String> {
    Environment::try_from_str(raw).map_err(|_| "--env must be dev or prod".to_owned())
}
