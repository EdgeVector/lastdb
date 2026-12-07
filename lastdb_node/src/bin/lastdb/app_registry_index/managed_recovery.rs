//! Rollback, revocation deactivation, rejected-source tracking, and version pruning.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use super::managed::{activate, app_root, lock, receipt, ManagedReceipt};
use super::managed_manifest::InstallPlan;
use super::managed_receipt_codec as receipt_codec;
use super::managed_steps::{steps, steps_quiet, StepPhase};
use super::{str_err, RECEIPT_FILE};

pub(crate) fn is_rejected_source(root: &Path, sha: &str) -> bool {
    fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
        .is_ok_and(|s| s.trim() == sha)
}

pub(crate) fn record_rejected_source(app: &str, sha: &str) -> Result<(), String> {
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        sha,
    )
    .map_err(str_err)
}

pub fn rollback(app: &str, home: &Path) -> Result<ManagedReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let rejected = receipt(&root.join("current"))?;
    let restored = restore_previous(&root, home)?;
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        rejected.sha,
    )
    .map_err(str_err)?;
    Ok(restored)
}

pub(crate) fn rollback_if_safe(
    app: &str,
    home: &Path,
    revocations: &[super::SignedAppRevocation],
    rotations: &[super::SignedAppKeyRotation],
) -> Result<ManagedReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let rejected = receipt(&root.join("current"))?;
    let target = fs::canonicalize(root.join("previous")).map_err(str_err)?;
    let versions_dir =
        fs::canonicalize(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)?;
    if !target.starts_with(versions_dir) {
        return Err("rollback target is outside app versions".into());
    }
    let prev_receipt = receipt(&target)?;
    if super::is_entry_revoked_with_rotations(&prev_receipt.listing, revocations, rotations) {
        return Err("previous release is also revoked".into());
    }
    let restored = restore_previous(&root, home)?;
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        rejected.sha,
    )
    .map_err(str_err)?;
    Ok(restored)
}

fn deactivate_active_app(
    root: &Path,
    home: &Path,
    app: &str,
) -> Result<(ManagedReceipt, bool), String> {
    let mut cur = receipt(&root.join("current"))?;
    if cur.inactive {
        return Ok((cur, false));
    }
    match super::register_grant::unregister(home, app) {
        Ok(_) => {}
        Err(error) if error.contains("failed to connect to daemon socket") => {
            eprintln!(
                "warning: could not unregister grant for deactivated app '{app}' because the node is not running ({error}); continuing deactivation"
            );
        }
        Err(error) => return Err(error),
    }
    let source = root.join("current/source");
    if let Ok(plan) = InstallPlan::load(&source, app) {
        let commands: BTreeSet<String> = plan.links.into_iter().map(|l| l.command).collect();
        super::remove::files::unlink_commands(app, root, &commands)?;
        if !plan.uninstall.is_empty() {
            let restricted = cur.listing.access.is_some();
            if let Err(err) = steps_quiet(
                &source,
                home,
                app,
                &plan.uninstall,
                restricted,
                StepPhase::Uninstall,
            ) {
                eprintln!(
                    "warning: uninstall hook for deactivated app '{app}' failed ({err}); continuing deactivation"
                );
            }
        }
    }
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        &cur.sha,
    )
    .map_err(str_err)?;
    cur.inactive = true;
    let raw = serde_json::to_vec_pretty(&receipt_codec::to_disk(&cur)).map_err(str_err)?;
    let receipt_path = root.join("current").join(RECEIPT_FILE);
    let tmp_path = root
        .join("current")
        .join(format!("{RECEIPT_FILE}.tmp-{}", std::process::id()));
    fs::write(&tmp_path, raw).map_err(str_err)?;
    fs::rename(&tmp_path, &receipt_path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        str_err(e)
    })?;
    Ok((cur, true))
}

pub(crate) fn deactivate_revoked(
    app: &str,
    home: &Path,
    revocation: &super::SignedAppRevocation,
) -> Result<ManagedReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let (cur, changed) = deactivate_active_app(&root, home, app)?;
    if !changed {
        return Ok(cur);
    }
    let reason_note = revocation
        .statement
        .reason
        .as_deref()
        .map(|r| {
            let clean: String = r.chars().filter(|c| !c.is_control()).collect();
            format!("; reason: {clean}")
        })
        .unwrap_or_default();
    let clean_target: String = revocation
        .statement
        .target
        .value
        .chars()
        .filter(|c| !c.is_control())
        .collect();
    eprintln!(
        "warning: deactivated compromised app '{}' ({} {}): matched signed revocation for {} '{}' (revoked_at={}, signer_key={}{reason_note})",
        app,
        cur.version,
        cur.sha,
        revocation.statement.target.target_type.as_str(),
        clean_target,
        revocation.statement.revoked_at,
        revocation.signer_key,
    );
    Ok(cur)
}

pub(crate) fn deactivate_dependent(
    app: &str,
    home: &Path,
    broken_dep: &str,
) -> Result<ManagedReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let (cur, changed) = deactivate_active_app(&root, home, app)?;
    if changed {
        eprintln!(
            "warning: deactivated dependent app '{app}' ({} {}) because required dependency '{broken_dep}' is no longer active",
            cur.version, cur.sha
        );
    }
    Ok(cur)
}

pub(super) fn restore_previous(root: &Path, home: &Path) -> Result<ManagedReceipt, String> {
    let target = fs::canonicalize(root.join("previous")).map_err(str_err)?;
    let versions_dir =
        fs::canonicalize(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)?;
    if !target.starts_with(versions_dir) {
        return Err("rollback target is outside app versions".into());
    }
    let prior = receipt(&target)?;
    super::dependency_state::check_change(&prior.app_id, Some(&prior.listing))?;
    if fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
        .is_ok_and(|s| s.trim() == prior.sha)
    {
        return Err(
            "previous source is held after rollback; explicit install consent is required".into(),
        );
    }
    let (_, _, api, outbox, min_api) = super::running_node(home)?;
    if !(min_api..=api).contains(&prior.listing.api_version)
        || prior
            .listing
            .outbox_format_version
            .is_some_and(|v| v != outbox)
    {
        return Err(
            "previous app does not match the running node app API; install the app again from the registry"
                .into(),
        );
    }
    let source = target.join("source");
    let plan = InstallPlan::load(&source, &prior.app_id)?;
    let restricted = prior.listing.access.is_some();
    // A restricted app is probed by `activate` -> `verify` after its prior schemas
    // and grant are restored, matching `stage`.
    if !restricted && !prior.inactive {
        steps(
            &source,
            home,
            &prior.app_id,
            &plan.probe,
            restricted,
            StepPhase::Registered,
        )?;
    }
    activate(root, &target, home, &prior)?;
    Ok(prior)
}

pub(crate) fn prune(root: &Path) -> Result<(), String> {
    let cur = fs::canonicalize(root.join("current")).ok();
    let prev = fs::canonicalize(root.join("previous")).ok();
    let mut versions = Vec::new();
    for e in fs::read_dir(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)? {
        let p = e.map_err(str_err)?.path();
        if let Ok(r) = receipt(&p) {
            versions.push((r.installed_at, p));
        }
    }
    versions.sort_by(|a, b| b.0.cmp(&a.0));
    let keep = |p: &Path| cur.as_deref() == Some(p) || prev.as_deref() == Some(p);
    for (_, p) in versions.into_iter().filter(|(_, p)| !keep(p)).skip(1) {
        fs::remove_dir_all(p).map_err(str_err)?;
    }
    Ok(())
}
