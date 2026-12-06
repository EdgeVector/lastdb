//! Rollback and deactivation fallback when an active installed app matches a signed revocation.

use std::path::Path;

use serde_json::json;

use super::lifecycle::{unlisted, upgrade_group, UpgradeTarget};
use super::{dependency_install, CatalogSource};
use crate::app_registry_index::{self as registry, managed as host};

pub(super) fn handle_revoked_group_error(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    group: &[UpgradeTarget],
    revocations: &[registry::SignedAppRevocation],
    error: String,
) -> Result<(Vec<serde_json::Value>, bool), String> {
    let any_revoked = group.iter().any(|target| {
        !target.cur.inactive
            && registry::matching_revocation(&target.cur.listing, revocations).is_some()
    });
    if !any_revoked {
        return Err(error);
    }
    let now = chrono::Utc::now().to_rfc3339();
    let mut rows = Vec::new();
    let mut clean_targets = Vec::new();
    for target in group {
        let Some(rev) = (!target.cur.inactive)
            .then(|| registry::matching_revocation(&target.cur.listing, revocations))
            .flatten()
        else {
            clean_targets.push(UpgradeTarget {
                app: target.app.clone(),
                cur: target.cur.clone(),
                channel: target.channel.clone(),
                index: target.index.clone(),
                stamp: target.stamp.clone(),
            });
            continue;
        };
        std::fs::write(&target.stamp, &now).map_err(|e| e.to_string())?;
        if let Ok(restored) = host::rollback_if_safe(&target.app, home, revocations) {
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
            rows.push(json!({
                "app": target.app,
                "state": "rolled_back",
                "revocation": rev,
                "receipt": restored,
            }));
        } else {
            let deactivated = host::deactivate_revoked(&target.app, home, rev)?;
            rows.push(json!({
                "app": target.app,
                "state": "deactivated",
                "revocation": rev,
                "receipt": deactivated,
            }));
        }
    }
    let mut failed = false;
    if !clean_targets.is_empty() {
        match upgrade_group(home, consent, polling, src, &clean_targets) {
            Ok((clean_rows, clean_failed)) => {
                rows.extend(clean_rows);
                failed |= clean_failed;
            }
            Err(clean_err) if polling && clean_targets.len() == 1 && unlisted(&clean_err) => {
                rows.push(
                    json!({"app": clean_targets[0].app, "state": "unlisted", "error": clean_err}),
                );
            }
            Err(clean_err) => {
                failed = true;
                for target in &clean_targets {
                    rows.push(json!({"app": target.app, "state": "red", "error": clean_err}));
                }
            }
        }
    }
    Ok((rows, failed))
}
