//! Owner opt-in grants for indexer apps.
//!
//! A schema-owning listing names indexer app ids in `indexers`. An indexer
//! listing sets `indexer: true`. When both are installed, the node grants the
//! indexer read access to the schemas the owner writes. The grant is removed
//! when the opt-in is withdrawn or either app is removed.

use std::collections::BTreeSet;
use std::path::Path;

use app_identity_crypto::{Access, SchemaSet, ALL_SCHEMAS};
use serde_json::{json, Value};

use super::managed::{self, ManagedReceipt};
use super::RECEIPT_FILE;

/// Recompute indexer read grants from every installed receipt.
pub(super) fn sync(home: &Path) -> Result<(), String> {
    let installed = installed_receipts()?;
    for indexer in installed.iter().filter(|r| r.listing.indexer == Some(true)) {
        apply_indexer(home, indexer, &installed)?;
    }
    Ok(())
}

/// After an app is removed, refresh grants for indexers that may have read it.
pub(super) fn sync_after_remove(home: &Path, removed: &str) -> Result<(), String> {
    let installed: Vec<_> = installed_receipts()?
        .into_iter()
        .filter(|r| r.app_id != removed)
        .collect();
    for indexer in installed.iter().filter(|r| r.listing.indexer == Some(true)) {
        apply_indexer(home, indexer, &installed)?;
    }
    Ok(())
}

fn apply_indexer(
    home: &Path,
    indexer: &ManagedReceipt,
    installed: &[ManagedReceipt],
) -> Result<(), String> {
    let Some(access) = indexer.listing.access.as_ref() else {
        return Ok(());
    };
    let mut read = schema_names(&access.read);
    for owner in installed {
        if owner.app_id == indexer.app_id {
            continue;
        }
        let Some(indexers) = owner.listing.indexers.as_ref() else {
            continue;
        };
        if !indexers.iter().any(|id| id == &indexer.app_id) {
            continue;
        }
        let Some(owner_access) = owner.listing.access.as_ref() else {
            continue;
        };
        read.extend(owner_write_schemas(owner, owner_access)?);
    }
    register_merged(home, &indexer.app_id, access, read)
}

fn owner_write_schemas(
    owner: &ManagedReceipt,
    access: &Access,
) -> Result<BTreeSet<String>, String> {
    match &access.write {
        SchemaSet::All(marker) if marker == ALL_SCHEMAS => owner_manifest_schemas(owner),
        SchemaSet::All(_) => Err(format!(
            "app '{}' has an invalid access.write marker",
            owner.app_id
        )),
        SchemaSet::Named(map) => Ok(map.keys().cloned().collect()),
    }
}

fn owner_manifest_schemas(owner: &ManagedReceipt) -> Result<BTreeSet<String>, String> {
    let path = managed::app_root(&owner.app_id)?.join("current/source/lastdb-app.json");
    let raw = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let manifest: Value = serde_json::from_slice(&raw).map_err(|e| e.to_string())?;
    let schemas = manifest
        .get("schemas")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("app '{}' manifest has no schemas list", owner.app_id))?;
    let mut names = BTreeSet::new();
    for entry in schemas {
        let Some(local) = entry.get("name").and_then(Value::as_str) else {
            continue;
        };
        let full = if local.contains('/') {
            local.to_owned()
        } else {
            format!("{}/{local}", owner.app_id)
        };
        names.insert(full);
    }
    Ok(names)
}

fn schema_names(side: &SchemaSet) -> BTreeSet<String> {
    match side {
        SchemaSet::All(_) => BTreeSet::new(),
        SchemaSet::Named(map) => map.keys().cloned().collect(),
    }
}

/// Same ceiling as `host/app_grants.rs` `MAX_NAMES`. A merged indexer read
/// list must fit one grant side; raising that host limit is a separate change.
const MAX_GRANT_NAMES: usize = 256;

fn register_merged(
    home: &Path,
    app_id: &str,
    access: &Access,
    read: BTreeSet<String>,
) -> Result<(), String> {
    let data = super::register_grant::app_data_dir(app_id)?;
    let read_value = if matches!(&access.read, SchemaSet::All(m) if m == ALL_SCHEMAS) {
        json!(ALL_SCHEMAS)
    } else {
        if read.len() > MAX_GRANT_NAMES {
            return Err(format!(
                "indexer '{app_id}' would read {} schemas after owner opt-ins; one grant side allows at most {MAX_GRANT_NAMES}",
                read.len()
            ));
        }
        json!(read.into_iter().collect::<Vec<_>>())
    };
    let body = json!({
        "app": app_id,
        "access": {
            "read": read_value,
            "write": access.write.registration_value(),
            "extensions": &access.extensions,
        },
        "data": data,
    });
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let raw = crate::uds_client::post_json_with_timeout(
        &socket,
        "/api/apps/register",
        &body,
        std::time::Duration::from_secs(5),
    )?;
    let reply = crate::uds_client::parse_json_response(&raw, "indexer access")?;
    if reply.get("app").and_then(Value::as_str) != Some(app_id) {
        return Err(format!("the node did not register indexer '{app_id}'"));
    }
    Ok(())
}

fn installed_receipts() -> Result<Vec<ManagedReceipt>, String> {
    let root = managed::apps_root()?;
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in std::fs::read_dir(root).map_err(|e| e.to_string())? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let current = path.join("current");
        if !current.join(RECEIPT_FILE).is_file() {
            continue;
        }
        out.push(managed::receipt(&current)?);
    }
    out.sort_by(|a, b| a.app_id.cmp(&b.app_id));
    Ok(out)
}
