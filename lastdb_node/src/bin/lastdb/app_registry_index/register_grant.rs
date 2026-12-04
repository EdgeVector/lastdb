//! Tell the running node which access the current version of an app declared.
//! A long-running process of that app is then served under the new lists.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};

use super::managed::ManagedReceipt;
use super::managed_manifest::InstallPlan;

const TIMEOUT: Duration = Duration::from_secs(5);

/// Register `receipt`'s access. An app that declares none is left unchanged.
pub(super) fn register(home: &Path, receipt: &ManagedReceipt) -> Result<(), String> {
    let Some(access) = receipt.listing.access.as_ref() else {
        return Ok(());
    };
    register_access(home, &receipt.app_id, access)
}

/// Register one app's access with the node, as the installer does after it places the schemas.
pub(crate) fn register_access(
    home: &Path,
    app_id: &str,
    access: &app_identity_crypto::Access,
) -> Result<(), String> {
    let data = app_data_dir(app_id)?;
    let body = json!({
        "app": app_id,
        "access": {
            "read": app_identity_crypto::registration_value(&access.read),
            "write": app_identity_crypto::registration_value(&access.write),
            "extensions": &access.extensions,
        },
        "data": data,
    });
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let raw =
        crate::uds_client::post_json_with_timeout(&socket, "/api/apps/register", &body, TIMEOUT)?;
    let reply = crate::uds_client::parse_json_response(&raw, "app access")?;
    if reply.get("app").and_then(Value::as_str) != Some(app_id) {
        return Err(format!("the node did not register app '{app_id}'"));
    }
    Ok(())
}

/// Drop this app's grant. `Ok(true)` means a grant was stored and is gone.
///
/// No stored grant is success (`Ok(false)`) and does not rewrite the file.
/// The caller's connect error is returned unchanged so a stopped node can be
/// told from a timeout or a refused request.
pub(super) fn unregister(home: &Path, app: &str) -> Result<bool, String> {
    let body = json!({ "app": app });
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let raw =
        crate::uds_client::post_json_with_timeout(&socket, "/api/apps/unregister", &body, TIMEOUT)?;
    let reply = crate::uds_client::parse_json_response(&raw, "app grant")?;
    if reply.get("app").and_then(Value::as_str) != Some(app) {
        return Err(format!("the node did not unregister app '{app}'"));
    }
    reply
        .get("removed")
        .and_then(Value::as_bool)
        .ok_or_else(|| format!("the node did not say whether app '{app}' was removed"))
}

/// Apply `new`'s grant state: register its access, or drop a prior grant if `old_restricted`.
pub(super) fn sync_grant(
    home: &Path,
    new: &ManagedReceipt,
    old_restricted: bool,
) -> Result<(), String> {
    if new.listing.access.is_some() {
        register(home, new)
    } else if old_restricted {
        unregister(home, &new.app_id)?;
        Ok(())
    } else {
        Ok(())
    }
}

/// Put the previous version back and register its access again (or drop the grant on first install).
pub(super) fn undo_activation(
    root: &Path,
    home: &Path,
    app_id: &str,
    old: Option<&Path>,
    owned: &HashSet<String>,
    snap: &[(PathBuf, Option<PathBuf>)],
) -> Result<(), String> {
    let mut errors = Vec::new();
    let Some(target) = old else {
        match std::fs::remove_file(root.join("current")) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => errors.push(format!("remove current link: {e}")),
        }
        if let Err(e) = super::managed_manifest::restore(snap) {
            errors.push(format!("restore command links: {e}"));
        }
        if let Err(e) = unregister(home, app_id) {
            errors.push(format!("unregister app grant: {e}"));
        }
        return finish_undo(&errors);
    };
    let flipped = match super::managed_manifest::flip(&root.join("current"), target) {
        Ok(()) => true,
        Err(e) => {
            errors.push(format!("restore current link: {e}"));
            false
        }
    };
    // Restore snapped command links and revoke/restore the daemon grant BEFORE running
    // prior `apply_links` / `post_install`, so a failing `post_install` never leaves new
    // command links or an expanded grant active.
    if let Err(e) = super::managed_manifest::restore(snap) {
        errors.push(format!("restore command links: {e}"));
    }
    let old_receipt = super::managed::receipt(target)
        .ok()
        .filter(|receipt| receipt.app_id == app_id);
    if let Some(receipt) = old_receipt
        .as_ref()
        .filter(|receipt| receipt.listing.access.is_some())
    {
        if let Err(e) = register(home, receipt) {
            errors.push(format!("restore app grant: {e}"));
        }
    } else if let Err(e) = unregister(home, app_id) {
        errors.push(format!("unregister app grant: {e}"));
    }
    if let (true, Some(receipt)) = (flipped, old_receipt.as_ref()) {
        match InstallPlan::load(&root.join("current/source"), &receipt.app_id) {
            Ok(plan) => {
                if let Err(e) = super::managed::apply_links(root, home, receipt, &plan, owned) {
                    errors.push(format!("restore prior app links: {e}"));
                }
            }
            Err(e) => errors.push(format!("load prior install manifest: {e}")),
        }
    }
    finish_undo(&errors)
}

fn finish_undo(errors: &[String]) -> Result<(), String> {
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn app_data_dir(app: &str) -> Result<String, String> {
    let app_data = super::managed::app_root(app)?.join("data");
    let data_text = app_data
        .to_str()
        .ok_or_else(|| {
            format!(
                "the app data folder must be an absolute path: {}",
                app_data.display()
            )
        })?
        .to_owned();
    if !app_data.is_absolute() {
        return Err(format!(
            "the app data folder must be an absolute path: {data_text}"
        ));
    }
    if std::fs::symlink_metadata(&app_data)
        .is_ok_and(|meta| meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err("the app data folder must be a directory and not a symlink".into());
    }
    let temp = app_data.join("tmp");
    std::fs::create_dir_all(&temp)
        .map_err(|error| format!("could not create {}: {error}", temp.display()))?;
    Ok(data_text)
}
