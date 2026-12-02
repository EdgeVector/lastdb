//! Manifest fields copied into the signed publish body: access, dependencies,
//! indexers, and the indexer flag. Channel checks for required app ids live here.

use crate::app_registry_index as registry;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;

use super::interface_publish::{declared_access, ListedSchema};

/// Require `access`, copy dependencies / indexers / indexer into `payload`.
pub(super) fn apply_manifest_fields(
    home: &Path,
    manifest: &Value,
    app_id: &str,
    channel: &str,
    listed: &[ListedSchema],
    payload: &mut Value,
) -> Result<(), String> {
    let Some(decl) = manifest.get("access") else {
        return Err(
            "manifest requires access: declare the schemas the app reads and writes".into(),
        );
    };
    let indexer = manifest_indexer(manifest)?;
    payload["access"] = declared_access(listed, decl, indexer, home)?;
    payload["dependencies"] = json!(manifest_app_ids(manifest, app_id, "dependencies")?);
    if let Some(indexers) = optional_app_ids(manifest, app_id, "indexers")? {
        payload["indexers"] = json!(indexers);
    }
    if indexer {
        payload["indexer"] = json!(true);
    }
    check_channel_dependencies(home, channel, app_id, payload)?;
    Ok(())
}

fn manifest_indexer(manifest: &Value) -> Result<bool, String> {
    match manifest.get("indexer") {
        None => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        Some(Value::Bool(false)) => {
            Err("manifest indexer must be true when present (omit the field otherwise)".into())
        }
        Some(_) => Err("manifest indexer must be a boolean".into()),
    }
}

fn manifest_app_ids(manifest: &Value, app_id: &str, key: &str) -> Result<Vec<String>, String> {
    let Some(value) = manifest.get(key) else {
        return Err(format!(
            "manifest requires {key}: a list of app ids (empty when none)"
        ));
    };
    parse_app_ids(value, app_id, key)
}

fn optional_app_ids(
    manifest: &Value,
    app_id: &str,
    key: &str,
) -> Result<Option<Vec<String>>, String> {
    let Some(value) = manifest.get(key) else {
        return Ok(None);
    };
    Ok(Some(parse_app_ids(value, app_id, key)?))
}

fn parse_app_ids(value: &Value, app_id: &str, key: &str) -> Result<Vec<String>, String> {
    let Some(items) = value.as_array() else {
        return Err(format!("manifest {key} must be a list of app ids"));
    };
    if items.len() > app_identity_crypto::MAX_DEPENDENCIES {
        return Err(format!(
            "manifest {key} must list at most {} app ids",
            app_identity_crypto::MAX_DEPENDENCIES
        ));
    }
    let mut ids = Vec::with_capacity(items.len());
    for item in items {
        let Some(name) = item.as_str() else {
            return Err(format!("manifest {key} entries must be app id strings"));
        };
        ids.push(name.to_owned());
    }
    if !app_identity_crypto::valid_dependencies(app_id, &ids) {
        return Err(format!(
            "manifest {key} must be valid app ids with no self-reference and no repeats"
        ));
    }
    Ok(ids)
}

fn check_channel_dependencies(
    home: &Path,
    channel: &str,
    app_id: &str,
    payload: &Value,
) -> Result<(), String> {
    let deps = payload
        .get("dependencies")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let indexers = payload
        .get("indexers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if deps.is_empty() && indexers.is_empty() {
        return Ok(());
    }
    let by_id = channel_apps(home, channel)?;
    for dep in &deps {
        let name = dep
            .as_str()
            .ok_or_else(|| "dependencies entries must be strings".to_string())?;
        let Some(entry) = by_id.get(name) else {
            return Err(format!(
                "dependency '{name}' is not a listed app on channel '{channel}'"
            ));
        };
        if entry
            .dependencies
            .as_ref()
            .is_some_and(|theirs| theirs.iter().any(|d| d == app_id))
        {
            return Err(format!(
                "mutual required dependency with '{name}': neither app could be installed first"
            ));
        }
    }
    for indexer in &indexers {
        let name = indexer
            .as_str()
            .ok_or_else(|| "indexers entries must be strings".to_string())?;
        let Some(entry) = by_id.get(name) else {
            return Err(format!(
                "indexer '{name}' is not a listed app on channel '{channel}'"
            ));
        };
        if entry.indexer != Some(true) {
            return Err(format!(
                "indexer '{name}' is listed on channel '{channel}' but does not declare indexer: true"
            ));
        }
    }
    Ok(())
}

/// Schema name → definition id from the running node (indexer publish path).
pub(super) fn node_definition_ids(
    home: &Path,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let sock = lastdb_node::lastdb_uds::socket_path(home);
    let held = crate::uds_client::get_path_retry(
        &sock,
        "/api/schemas?include_definition_ids=true",
        std::time::Duration::from_secs(30),
    )
    .and_then(|raw| crate::uds_client::parse_json_response(&raw, "GET /api/schemas"))
    .map_err(|e| format!("publish reads the running node for indexer schema ids: {e}"))?;
    let rows = held.get("data").unwrap_or(&held)["schemas"]
        .as_array()
        .ok_or_else(|| "the node's schema list has no schemas array".to_string())?;
    let mut out = std::collections::BTreeMap::new();
    for row in rows {
        let (Some(name), Some(id)) = (
            row.get("name").and_then(Value::as_str),
            row.get("definition_id").and_then(Value::as_str),
        ) else {
            continue;
        };
        out.insert(name.to_owned(), id.to_owned());
    }
    Ok(out)
}

fn channel_apps(
    home: &Path,
    channel: &str,
) -> Result<HashMap<String, registry::ListEntry>, String> {
    let loc = registry::IndexLocation::resolve(None, None)?;
    let (vk, _) = registry::resolve_list_trust_key(None, &loc, None)?;
    let (_, _, api, outbox, min_api) = registry::running_node(home)?;
    let mut list = crate::block_on(
        "publish catalog",
        registry::fetch_supported(&loc, channel, (min_api, api), &vk),
    )?;
    list.apps
        .retain(|e| e.outbox_format_version.is_none_or(|v| v == outbox));
    let mut by_id = HashMap::with_capacity(list.apps.len());
    let mut seen = HashSet::new();
    for entry in list.apps {
        if !seen.insert(entry.app_id.clone()) {
            continue;
        }
        by_id.insert(entry.app_id.clone(), entry);
    }
    Ok(by_id)
}
