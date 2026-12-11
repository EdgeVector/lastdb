//! `lastdb app list` command implementation with private-locator redaction.

use std::path::Path;

use lastdb_node::profile::endpoints::Environment;

use super::{
    incompatible_app_error, load_catalog, missing_app_error, parse_catalog_env, print_pretty_json,
    saved_private_locators, Catalog, CatalogSource,
};
use crate::app_registry_index as registry;

fn find_catalog_for_app(
    home: &Path,
    app_id: &str,
    src: &CatalogSource,
    env_override: Option<Environment>,
) -> Result<Catalog, String> {
    let explicit = registry::IndexLocation::has_explicit_source(src.index.as_deref());
    let primary = load_catalog(
        home,
        src.channel.as_deref(),
        src.index.as_deref(),
        env_override,
        src.trust_key.as_deref(),
        false,
    );
    if explicit {
        return primary;
    }
    let mut range_hint = None;
    let mut incompatible_found = false;
    match primary {
        Ok(cat) => {
            if cat.list.apps.iter().any(|e| e.app_id == app_id) {
                return Ok(cat);
            }
            incompatible_found |= cat.has_incompatible_app(app_id);
            range_hint = Some(cat.range);
        }
        Err(e) if e.starts_with(registry::NO_LIST_PREFIX) => {}
        Err(e) => return Err(e),
    }
    for loc in saved_private_locators(home, env_override)? {
        match load_catalog(
            home,
            src.channel.as_deref(),
            Some(&loc),
            env_override,
            src.trust_key.as_deref(),
            false,
        ) {
            Ok(cat) if cat.list.apps.iter().any(|e| e.app_id == app_id) => return Ok(cat),
            Ok(cat) => {
                incompatible_found |= cat.has_incompatible_app(app_id);
                range_hint = Some(cat.range);
            }
            Err(e) if e.starts_with(registry::NO_LIST_PREFIX) => {}
            Err(e) => return Err(e),
        }
    }
    if incompatible_found {
        return Err(incompatible_app_error(app_id));
    }
    let range = if let Some(r) = range_hint {
        r
    } else {
        let (_, _, api, _, min_api) = registry::running_node(home)?;
        (min_api, api)
    };
    let channel = src.channel.as_deref().unwrap_or(registry::DEFAULT_CHANNEL);
    Err(missing_app_error(app_id, channel, range, false))
}

pub(super) fn catalog_release(
    home: &Path,
    app_id: &str,
    src: &CatalogSource,
) -> Result<(Catalog, registry::ListEntry), String> {
    let env_override = parse_catalog_env(src.env.as_deref())?;
    let explicit = registry::IndexLocation::has_explicit_source(src.index.as_deref());
    let cat = find_catalog_for_app(home, app_id, src, env_override)?;
    let e = cat
        .list
        .apps
        .iter()
        .find(|e| e.app_id == app_id)
        .cloned()
        .ok_or_else(|| {
            if cat.has_incompatible_app(app_id) {
                incompatible_app_error(app_id)
            } else {
                missing_app_error(
                    app_id,
                    src.channel.as_deref().unwrap_or(registry::DEFAULT_CHANNEL),
                    cat.range,
                    explicit,
                )
            }
        })?;
    Ok((cat, e))
}

pub(super) fn list_apps(
    home: &Path,
    app_id: Option<&str>,
    catalog_entry: bool,
    json: bool,
    src: &CatalogSource,
) -> Result<(), String> {
    let Some(app_id) = app_id else {
        let env_override = parse_catalog_env(src.env.as_deref())?;
        return list_all_apps(home, json, src, env_override);
    };
    let (cat, e) = catalog_release(home, app_id, src)?;
    let (node_build, _) = &cat.node;
    let raw_index = cat.location.describe_interface(&e.channel, e.api_version);
    let index = registry::private_lists::redact_locator(&raw_index);
    if catalog_entry || json {
        print_pretty_json(&e);
    } else {
        println!(
            "{} {} @ {} ({})\n  publisher key: {}\n  source: {}\n  published at: {}\n  compatible listing for local LastDB {node_build} (app API {})\n  index: {index} (trust: {})",
            e.app_id, e.app_version, e.sha, e.channel, e.publisher_key,
            e.source, e.published_at, e.api_version, cat.trust
        );
    }
    Ok(())
}

fn list_all_apps(
    home: &Path,
    json: bool,
    src: &CatalogSource,
    env_override: Option<Environment>,
) -> Result<(), String> {
    let Catalog {
        list,
        incompatible,
        range: (min_api, api),
        ..
    } = load_catalog(
        home,
        src.channel.as_deref(),
        src.index.as_deref(),
        env_override,
        src.trust_key.as_deref(),
        false,
    )?;
    if json {
        print_pretty_json(&list);
    } else {
        println!(
            "# {} app API {min_api} to {api} · newest list app API {} sequence {} · generated {}",
            list.channel, list.api_version, list.seq, list.generated_at
        );
        for e in &list.apps {
            println!("{}\t{}\t{}", e.app_id, e.app_version, e.sha);
        }
        let skipped: Vec<&str> = incompatible
            .iter()
            .filter_map(|inc| inc.in_apps.then_some(inc.app_id.as_str()))
            .collect();
        if !skipped.is_empty() {
            eprintln!(
                "note: skipped {} app(s) requiring a newer LastDB version (run 'lastdb upgrade'): {}",
                skipped.len(),
                skipped.join(", ")
            );
        }
    }
    Ok(())
}
