//! Installed app status inspection and fleet/per-app upgrade operations.

use super::{dependency_install, parse_catalog_env, print_pretty_json, CatalogSource};
use crate::app_registry_index::{self as registry, managed as host};
use app_identity_crypto::DependencyRequirements;
use lastdb_node::profile::endpoints::Environment;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

fn installed_app_ids() -> Result<Vec<String>, String> {
    let root = host::apps_root()?;
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in std::fs::read_dir(root).map_err(|e| e.to_string())? {
        let e = entry.map_err(|e| e.to_string())?;
        if e.path()
            .join("current")
            .join(registry::RECEIPT_FILE)
            .is_file()
        {
            names.push(e.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

pub(super) struct UpgradeTarget {
    pub app: String,
    pub cur: host::ManagedReceipt,
    pub channel: String,
    pub index: Option<String>,
    pub stamp: PathBuf,
}

fn verify_and_skip(root: &Path, home: &Path) -> Result<Option<UpgradeTarget>, String> {
    let _set_lock = registry::dependency_state::lock()?;
    registry::dependency_transaction::recover(home)?;
    let _lock = host::lock(root)?;
    host::verify_or_restore(root, home, &host::receipt(&root.join("current"))?)?;
    Ok(None)
}

fn prepare_target(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    app: &str,
) -> Result<Option<UpgradeTarget>, String> {
    let root = host::app_root(app)?;
    let cur = host::receipt(&root.join("current"))?;
    if polling && cur.trust == "local-checkout" {
        return verify_and_skip(&root, home);
    }
    let env_override = parse_catalog_env(src.env.as_deref())?;
    let target_env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    let migrated = if src.index.is_none() && cur.index.trim().starts_with("lastsecrets://") {
        Some(
            registry::private_lists::saved_locator_for_account(
                target_env,
                &cur.listing.publisher_account,
            )?
            .ok_or_else(|| {
                format!(
                    "saved private registry index is no longer supported; run 'lastdb app show {app} --save'"
                )
            })?,
        )
    } else {
        None
    };
    let ch = src.channel.as_deref().unwrap_or(&cur.channel).to_owned();
    let stamp = root.join(disk_format::layout::MANAGED_LAST_CHECKED_FILE);
    if polling
        && consent.excluded.is_empty()
        && ch == "stable"
        && std::fs::metadata(&stamp)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|d| d.as_secs() < 3600)
    {
        return verify_and_skip(&root, home);
    }
    let default_public =
        lastdb_node::profile::endpoints::registry_index_url_for(target_env).trim_end_matches('/');
    let index = src.index.clone().or(migrated).or_else(|| {
        let cur_index = cur.index.trim().trim_end_matches('/');
        (env_override.is_none() && cur_index != default_public).then(|| cur.index.clone())
    });
    Ok(Some(UpgradeTarget {
        app: app.to_owned(),
        cur,
        channel: ch,
        index,
        stamp,
    }))
}

fn partition_targets(
    targets: Vec<UpgradeTarget>,
    installed: &BTreeMap<String, host::ManagedReceipt>,
) -> Vec<Vec<UpgradeTarget>> {
    let mut edges = BTreeMap::<String, BTreeSet<String>>::new();
    for (parent, receipt) in installed {
        for dep in receipt
            .listing
            .dependency_requirements()
            .unwrap_or_default()
            .keys()
        {
            edges.entry(parent.clone()).or_default().insert(dep.clone());
            edges.entry(dep.clone()).or_default().insert(parent.clone());
        }
    }
    let mut remaining: BTreeMap<String, UpgradeTarget> =
        targets.into_iter().map(|t| (t.app.clone(), t)).collect();
    let mut groups = Vec::new();
    while let Some(start) = remaining.keys().next().cloned() {
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::from([start]);
        let mut group = Vec::new();
        while let Some(node) = queue.pop_front() {
            if !visited.insert(node.clone()) {
                continue;
            }
            if let Some(target) = remaining.remove(&node) {
                group.push(target);
            }
            if let Some(neighbors) = edges.get(&node) {
                for next in neighbors {
                    if !visited.contains(next) {
                        queue.push_back(next.clone());
                    }
                }
            }
        }
        group.sort_by(|left, right| left.app.cmp(&right.app));
        groups.push(group);
    }
    groups
}

pub(super) fn upgrade_group(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    group: &[UpgradeTarget],
) -> Result<(Vec<serde_json::Value>, bool), String> {
    let ids: Vec<String> = group.iter().map(|t| t.app.clone()).collect();
    let root_channels: BTreeMap<String, String> = group
        .iter()
        .map(|t| (t.app.clone(), t.channel.clone()))
        .collect();
    let root_indexes: BTreeMap<String, String> = group
        .iter()
        .filter_map(|t| t.index.as_ref().map(|idx| (t.app.clone(), idx.clone())))
        .collect();
    let shared_channel = src.channel.clone().or_else(|| {
        let first = &group[0].channel;
        group
            .iter()
            .all(|t| &t.channel == first)
            .then(|| first.clone())
    });
    let effective = CatalogSource {
        env: src.env.clone(),
        channel: shared_channel,
        index: if group.len() == 1 {
            group[0].index.clone()
        } else {
            src.index.clone()
        },
        trust_key: src.trust_key.clone(),
    };
    let mut trust = (Vec::new(), Vec::new());
    let upgrade_res = dependency_install::upgrade(
        home,
        dependency_install::Consent {
            report: false,
            ..consent
        },
        &ids,
        &effective,
        &root_channels,
        &root_indexes,
        &mut trust,
    );
    match upgrade_res {
        Ok(receipts) => record_upgraded_group(polling, group, &receipts, &trust),
        Err(error) => super::revocation_enforce::handle_revoked_group_error(
            home, consent, polling, src, group, &trust, error,
        ),
    }
}

fn record_upgraded_group(
    polling: bool,
    group: &[UpgradeTarget],
    receipts: &[host::ManagedReceipt],
    trust: &super::revocation_enforce::TrustLinks,
) -> Result<(Vec<serde_json::Value>, bool), String> {
    let now = chrono::Utc::now().to_rfc3339();
    let mut rows = Vec::new();
    for target in group {
        std::fs::write(&target.stamp, &now).map_err(|e| e.to_string())?;
        let receipt = receipts.iter().find(|r| r.app_id == target.app);
        let changed = receipt.is_some_and(|r| {
            r.sha != target.cur.sha
                || r.channel != target.cur.channel
                || r.index != target.cur.index
        });
        let matched_rev = (!target.cur.inactive)
            .then(|| {
                registry::matching_revocation_with_rotations(
                    &target.cur.listing,
                    &trust.0,
                    &trust.1,
                )
            })
            .flatten();
        if let (Some(rev), Some(new_receipt)) =
            (matched_rev, receipt.filter(|r| r.sha != target.cur.sha))
        {
            eprintln!(
                "warning: app '{}' ({} {}) matched signed revocation for {} '{}'; switched to safe release {} ({})",
                target.app,
                target.cur.version,
                target.cur.sha,
                rev.statement.target.target_type.as_str(),
                rev.statement.target.value,
                new_receipt.version,
                new_receipt.sha,
            );
        }
        if !polling || changed {
            let mut row = json!({"app": target.app, "state": "current", "receipt": receipt, "receipts": receipts});
            if let Some(rev) = matched_rev.filter(|_| changed) {
                row["revocation"] = json!(rev);
            }
            rows.push(row);
        }
    }
    Ok((rows, false))
}

/// The resolver's answer when the selected registry lists no release of an app
/// (`dependency_resolve.rs`).
const UNLISTED_ERROR: &str = "no eligible signed release of";
/// Added by `Scope::explain` (`catalog_candidates.rs`) when the app's catalogue could
/// not be read. That is an outage, not an app the registry stopped listing.
const CATALOGUE_UNAVAILABLE: &str = "' is unavailable: ";

/// True when the app's catalogue was read and lists no release of it.
pub(super) fn unlisted(error: &str) -> bool {
    error.contains(UNLISTED_ERROR)
        && !error.contains(CATALOGUE_UNAVAILABLE)
        && !error.contains(super::INCOMPATIBLE_APP_NEEDLE)
}

/// `--accept-publisher` names one key, so it goes with exactly one app.
pub(super) fn one_app_for_publisher(accept: Option<&str>, apps: usize) -> Result<(), String> {
    if accept.is_some() && apps != 1 {
        return Err("--accept-publisher takes exactly one app".into());
    }
    Ok(())
}

pub(super) fn upgrade_apps(
    home: &Path,
    all: bool,
    consent: dependency_install::Consent<'_>,
    ids: &[String],
    src: &CatalogSource,
) -> Result<(), String> {
    let names = if all {
        installed_app_ids()?
    } else {
        ids.to_vec()
    };
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if polling && (consent.publisher.is_some() || consent.dependency_plan.is_some()) {
        return Err("the registry poll never accepts a changed publisher key".into());
    }
    if polling {
        host::trim_poll_logs();
    }
    one_app_for_publisher(consent.publisher, names.len())?;
    let (mut results, mut failed) = (Vec::new(), false);
    let mut targets = Vec::new();
    for app in &names {
        match prepare_target(home, consent, polling, src, app) {
            Ok(Some(target)) => targets.push(target),
            Ok(None) => {}
            Err(error) => {
                failed = true;
                results.push(json!({"app": app, "state": "red", "error": error}));
            }
        }
    }
    let groups = if all {
        let installed = registry::dependency_state::installed_quiet().unwrap_or_default();
        partition_targets(targets, &installed)
    } else if targets.is_empty() {
        Vec::new()
    } else {
        vec![targets]
    };
    for group in &groups {
        match upgrade_group(home, consent, polling, src, group) {
            Ok((rows, group_failed)) => {
                results.extend(rows);
                failed |= group_failed;
            }
            // An installed app whose registry no longer lists it (for example an app
            // that was turned off) has nothing to upgrade to. The updater reports it and
            // keeps the installed version, instead of failing every pass.
            Err(error) if polling && group.len() == 1 && unlisted(&error) => {
                results.push(json!({"app": group[0].app, "state": "unlisted", "error": error}));
            }
            Err(error) => {
                failed = true;
                if let Some(mut pending) = dependency_install::pending_error(&error) {
                    pending["app"] = json!(group[0].app);
                    if group.len() > 1 {
                        pending["apps"] = json!(group.iter().map(|t| &t.app).collect::<Vec<_>>());
                    }
                    results.push(pending);
                    continue;
                }
                let blocked = error.contains("--accept-dependency-plan")
                    || error.contains("--accept-install")
                    || error.contains(super::INCOMPATIBLE_APP_NEEDLE);
                let state = if blocked { "blocked" } else { "red" };
                for target in group {
                    results.push(json!({"app": target.app, "state": state, "error": error}));
                }
            }
        }
    }
    if !polling || !results.is_empty() {
        print_pretty_json(&results);
    }
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more app upgrades failed; prior versions retained".into())
}

pub(super) fn status_apps(home: &Path, app_id: Option<&str>, check: bool) -> Result<(), String> {
    let names = app_id.map_or_else(installed_app_ids, |app| Ok(vec![app.to_owned()]))?;
    let (mut rows, mut failed) = (Vec::new(), false);
    for app in names {
        let root = host::app_root(&app)?;
        match host::receipt(&root.join("current")) {
            Ok(mut r) => {
                // With --check: the app's probe, then one read through every field its
                // key its manifest declares. A probe can pass while the node refuses those.
                let probe = host::verify(&root, check.then_some(home), &r)
                    .and_then(|()| {
                        if check && !r.inactive {
                            registry::key_reads::check(&root, home, &r)
                        } else {
                            Ok(())
                        }
                    })
                    .err();
                failed |= probe.is_some();
                let state = match (probe.is_some(), r.inactive) {
                    (true, _) => "red",
                    (false, true) => "inactive",
                    (false, false) => "current",
                };
                let act = std::fs::read_link(root.join("current")).ok();
                let pri = std::fs::read_link(root.join("previous")).ok();
                r.index = registry::private_lists::redact_locator(&r.index);
                rows.push(json!({"app": app, "state": state, "installed_release": r.sha, "active_release": act, "prior_release": pri, "probe": probe, "receipt": r}));
            }
            Err(error) => {
                failed = true;
                rows.push(json!({"app": app, "state": "not_installed", "error": error}));
            }
        }
    }
    print_pretty_json(&rows);
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more apps are unhealthy".into())
}
