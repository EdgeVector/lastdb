//! Install an unlisted app from a local checkout through the managed installer.

use super::interface_publish::{declared_access, listed_schemas};
use super::publish_links::{manifest_dependencies, relationships};
use super::*;
use crate::app_registry_index::managed::ReceiptExt;
use crate::app_registry_index::{self as registry, local_checkout};
use lastdb_api::local::{AppAudience, AppManifest};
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
    let manifest = registry::managed_manifest::parse_manifest(&raw)
        .map_err(|e| format!("{}: {e}", canonical.display()))?;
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
    print_pretty_json(&[receipt.redacted()]);
    Ok(())
}

fn build_resolution(
    home: &Path,
    canonical: &Path,
    manifest: &AppManifest,
) -> Result<(registry::Resolution, String), String> {
    let app_id = manifest.app_id.as_str();
    if !registry::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let version = manifest.version.as_str();
    if !app_identity_crypto::valid_app_version(version) {
        return Err("version must be a valid SemVer 2.0.0 release without +build".into());
    }
    let listed = listed_schemas(manifest)?;
    let access = Some(declared_access(&listed, &manifest.access)?);
    let dependencies = Some(manifest_dependencies(manifest)?);
    let (indexers, indexer) = relationships(manifest)?;
    let audience = Some(
        match manifest.audience {
            AppAudience::Public => "public",
            AppAudience::Private => "private",
        }
        .to_owned(),
    );
    let registry::RunningNode {
        build,
        app_api_version: api_version,
        ..
    } = registry::running_node(home);
    let (source, sha, tree_sha256) = local_checkout::checkout_identity(canonical)?;
    let entry = registry::ListEntry {
        app_id: app_id.to_owned(),
        channel: registry::DEFAULT_CHANNEL.to_owned(),
        app_version: version.to_owned(),
        source,
        sha,
        api_version,
        lastdb_build: build,
        outbox_format_version: None,
        publisher_account: "local-checkout".to_owned(),
        publisher_key: "local-checkout".to_owned(),
        publisher_sig: String::new(),
        publisher_delegation: None,
        status: "unlisted".to_owned(),
        published_at: chrono::Utc::now().to_rfc3339(),
        audience,
        access,
        dependencies,
        indexers,
        indexer,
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
