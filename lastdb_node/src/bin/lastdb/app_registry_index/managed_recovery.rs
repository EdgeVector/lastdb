//! Rollback, revocation deactivation, rejected-source tracking, and version pruning.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::time::Duration;

use super::managed::{activate, app_root, check, lock, receipt, InstallReceipt, ReceiptExt};
use super::managed_manifest::{InstallPlan, InstallPlanExt as _};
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

pub fn rollback(app: &str, home: &Path) -> Result<InstallReceipt, String> {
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
) -> Result<InstallReceipt, String> {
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
    if super::is_entry_revoked_with_rotations(&prev_receipt.entry(), revocations, rotations) {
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
) -> Result<(InstallReceipt, bool), String> {
    let mut cur = receipt(&root.join("current"))?;
    if cur.inactive {
        return Ok((cur, false));
    }
    super::skill_exports::remove(&root.join("current"))?;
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
        let commands: BTreeSet<String> =
            plan.install.links.into_iter().map(|l| l.command).collect();
        super::remove::files::unlink_commands(app, root, &commands)?;
    }
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        &cur.sha,
    )
    .map_err(str_err)?;
    cur.inactive = true;
    let raw = serde_json::to_vec_pretty(&cur).map_err(str_err)?;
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
) -> Result<InstallReceipt, String> {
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
        cur.app_version,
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
) -> Result<InstallReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let (cur, changed) = deactivate_active_app(&root, home, app)?;
    if changed {
        eprintln!(
            "warning: deactivated dependent app '{app}' ({} {}) because required dependency '{broken_dep}' is no longer active",
            cur.app_version, cur.sha
        );
    }
    Ok(cur)
}

/// The wait before a failed health check of an installed app runs again.
const HEALTH_RECHECK_DELAY: Duration = Duration::from_secs(10);

/// Check the health of a release that is already active, and restore the previous one only
/// when the check fails twice. A probe that runs out of time never causes a rollback: the
/// release passed its probe when it was activated, and a busy machine slows every version.
pub(crate) fn verify_or_restore(
    root: &Path,
    home: &Path,
    current: &InstallReceipt,
) -> Result<(), String> {
    let Err(mut error) = check(root, Some(home), current) else {
        return Ok(());
    };
    if !error.timed_out() {
        std::thread::sleep(HEALTH_RECHECK_DELAY);
        match check(root, Some(home), current) {
            Ok(()) => return Ok(()),
            Err(again) => error = again,
        }
    }
    let timed_out = error.timed_out();
    let error = String::from(error);
    if timed_out {
        return Err(format!(
            "the health check of the current app ran out of time; kept the installed version: {error}"
        ));
    }
    restore_previous(root, home)?;
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        &current.sha,
    )
    .map_err(str_err)?;
    Err(format!(
        "current app failed its health check twice; restored previous version and held source: {error}"
    ))
}

pub(super) fn restore_previous(root: &Path, home: &Path) -> Result<InstallReceipt, String> {
    let target = fs::canonicalize(root.join("previous")).map_err(str_err)?;
    let versions_dir =
        fs::canonicalize(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)?;
    if !target.starts_with(versions_dir) {
        return Err("rollback target is outside app versions".into());
    }
    let prior = receipt(&target)?;
    super::dependency_state::check_change(&prior.app_id, Some(&prior.entry()))?;
    if fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
        .is_ok_and(|s| s.trim() == prior.sha)
    {
        return Err(
            "previous source is held after rollback; wait for a newer release, or retry it with `lastdb app install <app> --accept-install`".into(),
        );
    }
    if prior.listing.api_version != super::running_node(home)?.app_api_version {
        return Err(
            "previous app does not match the running node app API; install the app again from the registry"
                .into(),
        );
    }
    let source = target.join("source");
    let _plan = InstallPlan::load(&source, &prior.app_id)?;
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
            versions.push((r.installed_at_ms, p));
        }
    }
    versions.sort_by_key(|b| std::cmp::Reverse(b.0));
    let keep = |p: &Path| cur.as_deref() == Some(p) || prev.as_deref() == Some(p);
    for (_, p) in versions.into_iter().filter(|(_, p)| !keep(p)).skip(1) {
        fs::remove_dir_all(p).map_err(str_err)?;
    }
    Ok(())
}
