//! Installed app status inspection and fleet/per-app upgrade operations.

use super::{dependency_install, parse_catalog_env, CatalogSource};
use crate::app_registry_index::managed::ReceiptExt;
#[path = "status_table.rs"]
mod status_table;
#[path = "upgrade_output.rs"]
mod upgrade_output;
use crate::app_registry_index::{self as registry, managed as host};
use app_identity_crypto::DependencyRequirements;
use lastdb_node::profile::endpoints::Environment;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
pub(super) use upgrade_output::{status_apps, UpgradeOutcome};

pub(super) fn installed_app_ids() -> Result<Vec<String>, String> {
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
    pub cur: host::ManagedAppReceiptFile,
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
    all: bool,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    app: &str,
) -> Result<Option<UpgradeTarget>, String> {
    let root = host::app_root(app)?;
    let cur = host::receipt(&root.join("current"))?;
    if (all || polling) && cur.trust == "local-checkout" {
        return verify_and_skip(&root, home);
    }
    let env_override = parse_catalog_env(src.env.as_deref())?;
    let target_env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    // A receipt from an older CLI can hold a retired `lastsecrets://` index or an
    // account-only private locator: upgrade from this app's own saved locator.
    let cur_trimmed = cur.index.trim();
    let migrated = if src.index.is_none()
        && (cur_trimmed.starts_with("lastsecrets://")
            || registry::private_lists::is_account_only_locator(cur_trimmed))
    {
        let saved = registry::private_lists::saved_locator_for_app(
            target_env,
            &cur.listing.publisher_account,
            Some(app),
        )?;
        if cur_trimmed.starts_with("lastsecrets://") {
            Some(saved.ok_or_else(|| {
                format!(
                    "saved private registry index is no longer supported; run 'lastdb app show {app} --save'"
                )
            })?)
        } else {
            saved.filter(|loc| loc != cur_trimmed)
        }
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
        if cur.trust == "local-checkout" {
            return None;
        }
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
    installed: &BTreeMap<String, host::ManagedAppReceiptFile>,
) -> Vec<Vec<UpgradeTarget>> {
    let mut edges = BTreeMap::<String, BTreeSet<String>>::new();
    for (parent, receipt) in installed {
        for dep in receipt
            .entry()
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
) -> Result<(Vec<UpgradeOutcome>, bool), String> {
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
    receipts: &[host::ManagedAppReceiptFile],
    trust: &super::revocation_enforce::TrustLinks,
) -> Result<(Vec<UpgradeOutcome>, bool), String> {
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
                    &target.cur.entry(),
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
            rows.push(UpgradeOutcome::Current {
                app: target.app.clone(),
                changed,
                receipt: receipt.cloned(),
                revocation: matched_rev.filter(|_| changed).cloned(),
            });
        }
    }
    Ok((rows, false))
}

/// The resolver's answer when the selected registry lists no release of an app
/// (`dependency_resolve.rs`).
const UNLISTED_ERROR: &str = super::APP_NOT_FOUND_PREFIX;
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
    if polling {
        host::trim_poll_logs();
    }
    if polling && consent.publisher.is_some() {
        return Err("the registry poll never accepts a changed publisher key".into());
    }
    one_app_for_publisher(consent.publisher, names.len())?;
    let (mut results, mut failed) = (Vec::new(), false);
    let mut targets = Vec::new();
    for app in &names {
        match prepare_target(home, all, consent, polling, src, app) {
            Ok(Some(target)) => targets.push(target),
            Ok(None) => {}
            Err(error) => {
                failed = true;
                results.push(UpgradeOutcome::ErrorState {
                    app: app.clone(),
                    state: "red",
                    error: registry::private_lists::redact_locator(&error),
                });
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
            Err(error) => {
                let apps: Vec<&str> = group.iter().map(|t| t.app.as_str()).collect();
                let is_unlisted = unlisted(&error);
                failed |= upgrade_output::push_group_error(
                    &mut results,
                    &apps,
                    polling,
                    is_unlisted,
                    &error,
                );
            }
        }
    }
    upgrade_output::emit(&results, consent.json, polling);
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more app upgrades failed; prior versions retained".into())
}
