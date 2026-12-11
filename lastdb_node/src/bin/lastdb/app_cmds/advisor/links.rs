//! Links a listing creates from the app manifest: dependencies, schema reads
//! of other apps, and indexer opt-ins when the `indexers` field is present.

use super::review::advice_messages_for_manifest;
use app_identity_crypto::DependencyDeclaration;
use lastdb_api::access::ManifestSchemaSide;
use lastdb_api::local::AppManifest;
use std::path::Path;

/// One link the signed listing will expose to ranking and installers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListingLink {
    kind: &'static str,
    target: String,
    detail: Option<String>,
}

/// Print advisor warnings and listing links for publish / prepare.
/// Advice never fails the publish path.
pub(crate) fn print_publish_notes(
    manifest_path: &Path,
    env: &str,
    channel: &str,
) -> Result<(), String> {
    let path = manifest_path
        .canonicalize()
        .map_err(|error| error.to_string())?;
    let manifest = crate::app_registry_index::managed_manifest::parse_manifest(
        &std::fs::read(&path).map_err(|error| error.to_string())?,
    )?;
    let app_id = manifest.app_id.as_str();
    let messages = advice_messages_for_manifest(&manifest, env, channel);
    // stderr so `--json` / piped publish responses stay machine-readable on stdout.
    if messages.is_empty() {
        eprintln!("Schema advice: no findings");
    } else {
        eprintln!("Schema advice:");
        for message in &messages {
            eprintln!("  {message}");
        }
    }
    print_listing_links(&listing_links(&manifest, app_id));
    Ok(())
}

/// Collect the links implied by a validated manifest.
fn listing_links(manifest: &AppManifest, app_id: &str) -> Vec<ListingLink> {
    let mut links = Vec::new();
    if let Ok(deps) = app_identity_crypto::Dependencies::Ranges(manifest.dependencies.clone())
        .requirements(app_id)
    {
        for (dep, range) in deps {
            links.push(ListingLink {
                kind: "dependency",
                target: dep,
                detail: Some(range),
            });
        }
    }
    for indexer in &manifest.indexers {
        links.push(ListingLink {
            kind: "indexer",
            target: indexer.clone(),
            detail: None,
        });
    }
    for schema in access_reads(manifest) {
        let Some(owner) = schema.split_once('/').map(|(owner, _)| owner) else {
            continue;
        };
        if owner == app_id || owner == "*" {
            continue;
        }
        links.push(ListingLink {
            kind: "schema_read",
            target: schema.to_owned(),
            detail: Some(format!("owner {owner}")),
        });
    }
    links
}

fn access_reads(manifest: &AppManifest) -> Vec<&str> {
    match &manifest.access.read {
        ManifestSchemaSide::Names(names) => names.0.iter().map(String::as_str).collect(),
        ManifestSchemaSide::All(_) => vec!["*"],
    }
}

fn print_listing_links(links: &[ListingLink]) {
    if links.is_empty() {
        eprintln!("Listing links: none");
        return;
    }
    eprintln!("Listing links:");
    for link in links {
        match &link.detail {
            Some(detail) => eprintln!("  {}: {} ({detail})", link.kind, link.target),
            None => eprintln!("  {}: {}", link.kind, link.target),
        }
    }
}
