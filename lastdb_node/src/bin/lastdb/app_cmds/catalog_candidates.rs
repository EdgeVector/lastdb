//! Full currently eligible release sets for dependency resolution.

use super::{load_catalog, parse_catalog_env, saved_private_locators, Catalog, CatalogSource};
use crate::app_registry_index::{self as registry, Resolution};
use app_identity_crypto::DependencyDeclaration;
use std::path::Path;

pub(super) fn resolution_candidates(
    home: &Path,
    source: &CatalogSource,
) -> Result<Vec<Resolution>, String> {
    if source.trust_key.is_some() || std::env::var_os(registry::TRUST_KEY_ENV).is_some() {
        return Err("managed installs require the pinned registry key".into());
    }
    let env = parse_catalog_env(source.env.as_deref())?;
    let explicit = registry::IndexLocation::has_explicit_source(source.index.as_deref());
    let channel = source
        .channel
        .as_deref()
        .unwrap_or(registry::DEFAULT_CHANNEL)
        .to_owned();
    let mut indexes = vec![(source.index.clone(), channel.clone())];
    if !explicit {
        indexes.extend(
            saved_private_locators(home, env)?
                .into_iter()
                .map(|index| (Some(index), channel.clone())),
        );
    }
    let target_env =
        env.unwrap_or_else(lastdb_node::profile::endpoints::Environment::from_env_or_prod);
    for receipt in registry::dependency_state::installed()?.into_values() {
        let index = if explicit {
            source.index.clone()
        } else {
            Some(receipt.index)
        };
        let location = registry::IndexLocation::resolve(index.as_deref(), env)?;
        let other_environment = location
            .raw_url_base()
            .and_then(lastdb_node::profile::endpoints::environment_for_registry_index_url)
            .is_some_and(|found| found != target_env);
        if !other_environment {
            let candidate = (index, receipt.channel);
            if !indexes.contains(&candidate) {
                indexes.push(candidate);
            }
        }
    }
    let (_, _, _, outbox, _) = registry::running_node(home)?;
    let mut candidates = Vec::new();
    for (index, channel) in indexes {
        let catalog = match load_catalog(home, Some(&channel), index.as_deref(), env, None) {
            Ok(catalog) => catalog,
            Err(e) if e.starts_with(registry::NO_LIST_PREFIX) => continue,
            Err(e) => return Err(e),
        };
        append_candidates(&mut candidates, catalog, outbox)?;
    }
    Ok(candidates)
}

fn append_candidates(
    rows: &mut Vec<Resolution>,
    catalog: Catalog,
    outbox: u32,
) -> Result<(), String> {
    let Catalog {
        list,
        location,
        trust,
        ..
    } = catalog;
    let raw_base = location.raw_url_base().map(str::to_owned);
    for entry in list.apps.into_iter().chain(list.releases) {
        if entry
            .outbox_format_version
            .is_some_and(|version| version != outbox)
        {
            continue;
        }
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(app_identity_crypto::Dependencies::is_versioned);
        let same_version = rows.iter().find(|row| {
            row.entry.app_id == entry.app_id && row.entry.app_version == entry.app_version
        });
        if same_version.is_some_and(|old| {
            versioned
                && (old.entry.source != entry.source
                    || old.entry.sha != entry.sha
                    || old.entry.publisher_key != entry.publisher_key)
        }) {
            return Err(format!(
                "registry disagrees on immutable release {} {}",
                entry.app_id, entry.app_version
            ));
        }
        if rows.iter().any(|row| row.entry == entry) {
            continue;
        }
        rows.push(Resolution {
            index: location.describe_interface(&entry.channel, entry.api_version),
            raw_base: raw_base.clone(),
            entry,
            trust: trust.clone(),
        });
    }
    Ok(())
}
