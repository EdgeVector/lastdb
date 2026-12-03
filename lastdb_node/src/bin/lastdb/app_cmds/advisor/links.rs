//! Links a listing creates from the app manifest: dependencies, schema reads
//! of other apps, and indexer opt-ins when the `indexers` field is present.

use super::review::advice_messages_for_manifest;
use app_identity_crypto::DependencyDeclaration;
use serde_json::Value;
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
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(&path).map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
    let app_id = manifest["app_id"].as_str().unwrap_or("");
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
fn listing_links(manifest: &Value, app_id: &str) -> Vec<ListingLink> {
    let mut links = Vec::new();
    if let Some(deps) = manifest
        .get("dependencies")
        .and_then(|value| {
            serde_json::from_value::<app_identity_crypto::Dependencies>(value.clone()).ok()
        })
        .and_then(|deps| deps.requirements(app_id).ok())
    {
        for (dep, range) in deps {
            links.push(ListingLink {
                kind: "dependency",
                target: dep,
                detail: Some(range),
            });
        }
    }
    if let Some(indexers) = manifest.get("indexers").and_then(Value::as_array) {
        for indexer in indexers.iter().filter_map(Value::as_str) {
            links.push(ListingLink {
                kind: "indexer",
                target: indexer.to_owned(),
                detail: None,
            });
        }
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

fn access_reads(manifest: &Value) -> Vec<&str> {
    let Some(access) = manifest.get("access") else {
        return Vec::new();
    };
    match access.get("read") {
        Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
        Some(Value::String(star)) if star == "*" => vec!["*"],
        _ => Vec::new(),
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
