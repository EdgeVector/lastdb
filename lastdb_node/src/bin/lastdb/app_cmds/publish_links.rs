//! Preserve every optional publisher-signed relationship in the registry contract.

use app_identity_crypto::DependencyDeclaration;
use serde_json::Value;

/// Required manifest `dependencies`: an object mapping app ids to npm version ranges,
/// or a legacy app-id list (no self, no repeats, at most 256).
pub(super) fn manifest_dependencies(
    manifest: &Value,
    app_id: &str,
) -> Result<app_identity_crypto::Dependencies, String> {
    let Some(value) = manifest.get("dependencies") else {
        return Err(
            "manifest requires dependencies: an object mapping app ids to npm version ranges (empty when none)"
                .into(),
        );
    };
    let deps: app_identity_crypto::Dependencies =
        serde_json::from_value(value.clone()).map_err(|_| {
            "dependencies must map app ids to npm ranges, or be a historical app id list"
        })?;
    deps.requirements(app_id)?;
    Ok(deps)
}

pub(super) fn copy_relationships(
    manifest: &Value,
    app: &str,
    payload: &mut Value,
) -> Result<(), String> {
    if let Some(indexers) = manifest.get("indexers") {
        let ids: Vec<String> = serde_json::from_value(indexers.clone())
            .map_err(|_| "indexers must be an array of app ids")?;
        if !app_identity_crypto::valid_dependencies(app, &ids) {
            return Err("indexers contain an invalid, duplicate or self app id".into());
        }
        payload["indexers"] = indexers.clone();
    }
    if let Some(indexer) = manifest.get("indexer") {
        if indexer.as_bool() != Some(true) {
            return Err("indexer must be true when declared".into());
        }
        payload["indexer"] = indexer.clone();
    }
    Ok(())
}
