//! Rollback, deactivation fallback, and dependent cascade when an active installed app
//! matches a signed revocation.

use std::collections::BTreeMap;
use std::path::Path;

use app_identity_crypto::DependencyRequirements as _;

use super::lifecycle::{unlisted, upgrade_group, UpgradeOutcome, UpgradeTarget};
use super::{dependency_install, CatalogSource};
use crate::app_registry_index::{self as registry, managed as host};

pub(super) type TrustLinks = (
    Vec<registry::SignedAppRevocation>,
    Vec<registry::SignedAppKeyRotation>,
);

pub(super) fn handle_revoked_group_error(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    group: &[UpgradeTarget],
    trust: &TrustLinks,
    error: String,
) -> Result<(Vec<UpgradeOutcome>, bool), String> {
    let (revocations, rotations) = (&trust.0, &trust.1);
    let any_revoked = group.iter().any(|target| {
        !target.cur.inactive
            && registry::matching_revocation_with_rotations(
                &target.cur.listing,
                revocations,
                rotations,
            )
            .is_some()
    });
    if !any_revoked {
        return Err(error);
    }
    let now = chrono::Utc::now().to_rfc3339();
    let mut rows = Vec::new();
    let mut clean_targets = Vec::new();
    for target in group {
        let Some(rev) = (!target.cur.inactive)
            .then(|| {
                registry::matching_revocation_with_rotations(
                    &target.cur.listing,
                    revocations,
                    rotations,
                )
            })
            .flatten()
        else {
            clean_targets.push(clone_target(target));
            continue;
        };
        std::fs::write(&target.stamp, &now).map_err(|e| e.to_string())?;
        rows.push(enforce_revoked_target(
            home,
            target,
            rev,
            revocations,
            rotations,
        )?);
    }
    let failed = retry_clean_targets(home, consent, polling, src, &clean_targets, &mut rows)?;
    enforce_unsatisfied_dependents(home, revocations, rotations, &mut rows)?;
    Ok((rows, failed))
}

fn retry_clean_targets(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    clean_targets: &[UpgradeTarget],
    rows: &mut Vec<UpgradeOutcome>,
) -> Result<bool, String> {
    if clean_targets.is_empty() {
        return Ok(false);
    }
    match upgrade_group(home, consent, polling, src, clean_targets) {
        Ok((clean_rows, clean_failed)) => {
            rows.extend(clean_rows);
            Ok(clean_failed)
        }
        Err(clean_err) if polling && clean_targets.len() == 1 && unlisted(&clean_err) => {
            rows.push(UpgradeOutcome::ErrorState {
                app: clean_targets[0].app.clone(),
                state: "unlisted",
                error: registry::private_lists::redact_locator(&clean_err),
            });
            Ok(false)
        }
        Err(clean_err) => {
            let redacted = registry::private_lists::redact_locator(&clean_err);
            for target in clean_targets {
                rows.push(UpgradeOutcome::ErrorState {
                    app: target.app.clone(),
                    state: "red",
                    error: redacted.clone(),
                });
            }
            Ok(true)
        }
    }
}

fn clone_target(target: &UpgradeTarget) -> UpgradeTarget {
    UpgradeTarget {
        app: target.app.clone(),
        cur: target.cur.clone(),
        channel: target.channel.clone(),
        index: target.index.clone(),
        stamp: target.stamp.clone(),
    }
}

fn enforce_revoked_target(
    home: &Path,
    target: &UpgradeTarget,
    rev: &registry::SignedAppRevocation,
    revocations: &[registry::SignedAppRevocation],
    rotations: &[registry::SignedAppKeyRotation],
) -> Result<UpgradeOutcome, String> {
    if let Ok(restored) = host::rollback_if_safe(&target.app, home, revocations, rotations) {
        eprintln!(
            "warning: rolled back app '{}' from revoked {} ({}) to safe previous release {} ({}) due to signed revocation for {} '{}'",
            target.app,
            target.cur.version,
            target.cur.sha,
            restored.version,
            restored.sha,
            rev.statement.target.target_type.as_str(),
            rev.statement.target.value,
        );
        return Ok(UpgradeOutcome::RolledBack {
            app: target.app.clone(),
            receipt: restored,
            revocation: Some(rev.clone()),
            unsatisfied_dependency: None,
        });
    }
    let deactivated = host::deactivate_revoked(&target.app, home, rev)?;
    Ok(UpgradeOutcome::Deactivated {
        app: target.app.clone(),
        receipt: deactivated,
        revocation: Some(rev.clone()),
        unsatisfied_dependency: None,
    })
}

fn first_broken_dependency(
    receipt: &host::ManagedReceipt,
    installed: &BTreeMap<String, host::ManagedReceipt>,
) -> Result<Option<String>, String> {
    let legacy = matches!(
        receipt.listing.dependencies,
        Some(app_identity_crypto::Dependencies::Legacy(_))
    );
    for (dep_id, range) in receipt.listing.dependency_requirements()? {
        let Some(dep) = installed.get(&dep_id).filter(|d| !d.inactive) else {
            return Ok(Some(dep_id));
        };
        if !app_identity_crypto::dependency_satisfies(&dep.version, &range, legacy)? {
            return Ok(Some(dep_id));
        }
    }
    Ok(None)
}

fn enforce_unsatisfied_dependents(
    home: &Path,
    revocations: &[registry::SignedAppRevocation],
    rotations: &[registry::SignedAppKeyRotation],
    rows: &mut Vec<UpgradeOutcome>,
) -> Result<(), String> {
    loop {
        let installed = registry::dependency_state::installed_quiet()?;
        let mut next_unsatisfied: Option<(String, String)> = None;
        for (app, receipt) in &installed {
            if receipt.inactive {
                continue;
            }
            if let Some(broken_dep) = first_broken_dependency(receipt, &installed)? {
                next_unsatisfied = Some((app.clone(), broken_dep));
                break;
            }
        }
        let Some((app, broken_dep)) = next_unsatisfied else {
            break;
        };
        if let Ok(restored) = host::rollback_if_safe(&app, home, revocations, rotations) {
            let refreshed = registry::dependency_state::installed_quiet()?;
            if first_broken_dependency(&restored, &refreshed)?.is_none() {
                rows.push(UpgradeOutcome::RolledBack {
                    app,
                    receipt: restored,
                    revocation: None,
                    unsatisfied_dependency: Some(broken_dep),
                });
                continue;
            }
        }
        let deactivated = host::deactivate_dependent(&app, home, &broken_dep)?;
        rows.push(UpgradeOutcome::Deactivated {
            app,
            receipt: deactivated,
            revocation: None,
            unsatisfied_dependency: Some(broken_dep),
        });
    }
    Ok(())
}
