//! Preserve every optional publisher-signed relationship in the registry contract.

use serde_json::Value;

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
