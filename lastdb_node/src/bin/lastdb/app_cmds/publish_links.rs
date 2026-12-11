//! Preserve every optional publisher-signed relationship in the registry contract.

use app_identity_crypto::DependencyDeclaration;
use lastdb_api::local::AppManifest;

/// Manifest `dependencies`: app ids mapped to npm version ranges.
pub(super) fn manifest_dependencies(
    manifest: &AppManifest,
) -> Result<app_identity_crypto::Dependencies, String> {
    let deps = app_identity_crypto::Dependencies::Ranges(manifest.dependencies.clone());
    deps.requirements(&manifest.app_id)?;
    Ok(deps)
}

/// The publisher-signed `indexers` and `indexer` of the manifest, as the listing carries them.
pub(super) fn relationships(
    manifest: &AppManifest,
) -> Result<(Option<Vec<String>>, Option<bool>), String> {
    let indexers = if manifest.indexers.is_empty() {
        None
    } else {
        if !app_identity_crypto::valid_dependencies(&manifest.app_id, &manifest.indexers) {
            return Err("indexers contain an invalid, duplicate or self app id".into());
        }
        Some(manifest.indexers.clone())
    };
    Ok((indexers, manifest.indexer.map(|_| true)))
}
