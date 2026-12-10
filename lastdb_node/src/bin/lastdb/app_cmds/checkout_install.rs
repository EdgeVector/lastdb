//! Install an unlisted app from a local checkout through the managed installer.

use super::interface_publish::{declared_access, listed_schemas};
use super::publish_links::{copy_relationships, manifest_dependencies};
use super::*;
use crate::app_registry_index::{self as registry, local_checkout};
use serde_json::Value;
use std::path::Path;

pub(super) fn install(
    home: &Path,
    dir: &Path,
    accept_install: bool,
    inactive: bool,
    json: bool,
) -> Result<(), String> {
    let canonical = dir
        .canonicalize()
        .map_err(|e| format!("{}: {e}", dir.display()))?;
    if !canonical.is_dir() {
        return Err(format!("{} is not a directory", canonical.display()));
    }
    let raw = registry::read_checkout_manifest(&canonical)?;
    let manifest: Value =
        serde_json::from_slice(&raw).map_err(|e| format!("{}: {e}", canonical.display()))?;
    let (resolution, tree_sha256) = build_resolution(home, &canonical, &manifest)?;
    let receipt = local_checkout::install(
        &resolution,
        &canonical,
        &tree_sha256,
        home,
        local_checkout::CheckoutInstallOpts {
            accept_install,
            inactive,
            json,
        },
    )?;
    print_pretty_json(&[receipt]);
    Ok(())
}

fn build_resolution(
    home: &Path,
    canonical: &Path,
    manifest: &Value,
) -> Result<(registry::Resolution, String), String> {
    let app_id = manifest["app_id"]
        .as_str()
        .ok_or("manifest requires app_id")?;
    if !registry::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let version = manifest["version"]
        .as_str()
        .ok_or("manifest requires version")?;
    if !app_identity_crypto::valid_app_version(version) {
        return Err("version must be a valid SemVer 2.0.0 release without +build".into());
    }
    let decl = manifest.get("access").ok_or("manifest requires access")?;
    let listed = listed_schemas(manifest, app_id)?;
    let access =
        Some(serde_json::from_value(declared_access(&listed, decl)?).map_err(|e| e.to_string())?);
    let dependencies = manifest
        .get("dependencies")
        .is_some()
        .then(|| manifest_dependencies(manifest, app_id))
        .transpose()?;
    let mut extras = serde_json::json!({});
    copy_relationships(manifest, app_id, &mut extras)?;
    let audience = manifest
        .get("audience")
        .map(|v| {
            v.as_str()
                .filter(|s| *s == "public" || *s == "private")
                .map(str::to_owned)
                .ok_or_else(|| "manifest audience must be public or private".to_owned())
        })
        .transpose()?;
    let (build, _, api_version, outbox, _) = registry::running_node(home)?;
    let outbox_format_version = manifest
        .get("outbox_format_version")
        .is_some()
        .then_some(outbox);
    let (source, sha, tree_sha256) = local_checkout::checkout_identity(canonical)?;
    let entry = registry::ListEntry {
        app_id: app_id.to_owned(),
        channel: registry::DEFAULT_CHANNEL.to_owned(),
        app_version: version.to_owned(),
        source,
        sha,
        api_version,
        lastdb_build: build,
        outbox_format_version,
        publisher_account: "local-checkout".to_owned(),
        publisher_key: "local-checkout".to_owned(),
        publisher_sig: String::new(),
        publisher_delegation: None,
        ci_run: None,
        status: "unlisted".to_owned(),
        published_at: chrono::Utc::now().to_rfc3339(),
        audience,
        access,
        dependencies,
        indexers: extras
            .get("indexers")
            .and_then(|v| serde_json::from_value(v.clone()).ok()),
        indexer: extras.get("indexer").and_then(Value::as_bool),
    };
    let resolution = registry::Resolution {
        entry,
        index: format!("file://{}", canonical.display()),
        raw_base: None,
        trust: "local-checkout".to_owned(),
        tarball: None,
        // A checkout has no registry list, so it carries no signed trust links.
        key_rotations: Vec::new(),
        revocations: Vec::new(),
    };
    Ok((resolution, tree_sha256))
}
