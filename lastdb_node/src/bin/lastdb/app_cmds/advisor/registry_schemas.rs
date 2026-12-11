//! Verified catalog schema snapshot and portable definition-hash authentication for Advisor.

use app_identity_crypto::ListEntry;
use lastdb_api::DatabasesSchema;
use schema_service_core::advice::CatalogSchema;
use schema_service_core::ranking::RankDocument;
use schema_types::{DeclarativeSchemaDefinition, PortableSchemaId};
use std::collections::BTreeSet;

/// Verified rank document plus cryptographically hash-matched schema definitions.
pub(crate) struct RegistrySnapshot {
    pub(crate) rank: RankDocument,
    pub(super) definitions: Vec<DeclarativeSchemaDefinition>,
    pub(super) meta: Vec<CatalogMeta>,
}

pub(super) struct CatalogMeta {
    pub(super) app_id: String,
    pub(super) source: String,
    pub(super) sha: String,
    pub(super) channel: String,
    pub(super) api_version: u32,
    pub(super) schema_name: String,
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

pub(super) fn ranked_app_ids(rank: &RankDocument) -> BTreeSet<&str> {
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

pub(crate) fn prepare_definition(
    app_id: &str,
    entry: &DatabasesSchema,
) -> Result<DeclarativeSchemaDefinition, String> {
    let mut schema = DeclarativeSchemaDefinition::from_declared(entry.clone())
        .map_err(|error| format!("not a schema declaration: {error}"))?;
    let namespace = match schema.name.trim().split_once('/') {
        Some((namespace, _)) => namespace.to_owned(),
        None => app_id.to_owned(),
    };
    schema.normalize_owned_declaration("app_id", &namespace)?;
    Ok(schema)
}

pub(super) fn extract_verified_app_schemas(
    entry: &ListEntry,
    manifest: &lastdb_api::local::AppManifest,
    rank: &RankDocument,
) -> Result<Vec<(DeclarativeSchemaDefinition, CatalogMeta)>, String> {
    let mut rows = Vec::new();
    for schema in &manifest.schemas {
        let prepared = prepare_definition(&entry.app_id, schema).map_err(|error| {
            format!(
                "listed app {} schema could not be prepared: {error}",
                entry.app_id
            )
        })?;
        let Some(rank_row) = rank.schema(&prepared.name) else {
            continue;
        };
        let catalog_id = prepared.identity_hash.as_deref().ok_or_else(|| {
            format!(
                "listed app {} schema {} lacks catalog identity hash",
                entry.app_id, prepared.name
            )
        })?;
        let portable = PortableSchemaId::from_catalog(catalog_id, prepared.clone())?;
        if portable.as_str() != rank_row.definition_hash {
            let is_owner = prepared
                .name
                .split_once('/')
                .is_some_and(|(owner, _)| owner == entry.app_id);
            if is_owner {
                return Err(format!(
                    "listed app {} schema {} definition hash {} does not match signed rank hash {}",
                    entry.app_id,
                    prepared.name,
                    portable.as_str(),
                    rank_row.definition_hash
                ));
            }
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
