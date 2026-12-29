//! Compatibility tracking for catalogue resolution failure details.
//!
//! A list member this build cannot read is skipped. An app that is missing from a list that
//! skipped members is recorded as possibly needing a newer LastDB.

use std::collections::{BTreeMap, BTreeSet};

use app_identity_crypto::DependencyRequirements;
use lastdb_node::profile::endpoints::Environment;

use super::{Catalog, InstallReceipt, Resolution};
use crate::app_registry_index::{managed::ReceiptExt, ListEntry};

#[derive(Default)]
pub(in super::super::super) struct CompatibilityTracker {
    verified_current: BTreeSet<(String, String)>,
    verified_versions: BTreeSet<(String, String, String)>,
    incompatible_current: BTreeSet<(String, String)>,
    incompatible_versions: BTreeMap<(String, String), Vec<Option<String>>>,
    incompatible_any: BTreeSet<String>,
}

impl CompatibilityTracker {
    pub(in super::super::super) fn record(&mut self, catalog: &Catalog) {
        let channel = &catalog.list.channel;
        for entry in &catalog.list.apps {
            self.verified_current
                .insert((entry.app_id.clone(), channel.clone()));
            self.verified_versions.insert((
                entry.app_id.clone(),
                channel.clone(),
                entry.app_version.clone(),
            ));
        }
        for entry in &catalog.list.releases {
            self.verified_versions.insert((
                entry.app_id.clone(),
                channel.clone(),
                entry.app_version.clone(),
            ));
        }
    }

    pub(in super::super::super) fn record_incompatible_app(&mut self, app_id: &str, channel: &str) {
        self.incompatible_any.insert(app_id.to_owned());
        self.incompatible_current
            .insert((app_id.to_owned(), channel.to_owned()));
        let versions = self
            .incompatible_versions
            .entry((app_id.to_owned(), channel.to_owned()))
            .or_default();
        if !versions.contains(&None) {
            versions.push(None);
        }
    }

    pub(in super::super::super) fn incompatible_requested<'a>(
        &self,
        requested: &'a [String],
        root_channels: &BTreeMap<String, String>,
        default_channel: &str,
    ) -> Option<&'a str> {
        for app in requested {
            let ch = root_channels
                .get(app)
                .map_or(default_channel, String::as_str);
            let key = (app.clone(), ch.to_owned());
            if self.incompatible_current.contains(&key) && !self.verified_current.contains(&key) {
                return Some(app.as_str());
            }
        }
        None
    }

    /// Refuse silently falling back to a historical release of any resolved app
    /// (including transitive dependencies) when a quarantined current/newer entry
    /// in the same channel would satisfy all requirements of the effective
    /// installed-plus-selected dependency graph.
    pub(in super::super::super) fn incompatible_selected(
        &self,
        selected: &[Resolution],
        installed: &BTreeMap<String, InstallReceipt>,
    ) -> Result<Option<String>, String> {
        let selected_ids: BTreeSet<&str> = selected
            .iter()
            .map(|row| row.entry.app_id.as_str())
            .collect();
        let mut constraints: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let installed_entries: Vec<ListEntry> = installed
            .iter()
            .filter(|(app, _)| !selected_ids.contains(app.as_str()))
            .map(|(_, receipt)| receipt.entry())
            .collect();
        for entry in selected
            .iter()
            .map(|row| &row.entry)
            .chain(installed_entries.iter())
        {
            for (dep, range) in entry.dependency_requirements()? {
                constraints.entry(dep).or_default().push(range);
            }
        }
        for row in selected {
            let unchanged_installed = installed.get(&row.entry.app_id).is_some_and(|prior| {
                prior.sha == row.entry.sha
                    && prior.app_version == row.entry.app_version
                    && prior.channel.name() == row.entry.channel
                    && prior.publisher == row.entry.publisher_key
            });
            if unchanged_installed {
                continue;
            }
            let key = (row.entry.app_id.clone(), row.entry.channel.clone());
            let Some(inc_versions) = self.incompatible_versions.get(&key) else {
                continue;
            };
            let reqs = constraints
                .get(&row.entry.app_id)
                .map_or(&[][..], Vec::as_slice);
            for inc_ver in inc_versions {
                let Some(ver) = inc_ver.as_deref() else {
                    if !self.verified_current.contains(&key) {
                        return Ok(Some(row.entry.app_id.clone()));
                    }
                    continue;
                };
                if self.verified_versions.contains(&(
                    row.entry.app_id.clone(),
                    row.entry.channel.clone(),
                    ver.to_owned(),
                )) {
                    continue;
                }
                if app_identity_crypto::compare_versions(ver, &row.entry.app_version)?.is_lt() {
                    continue;
                }
                let mut satisfies = true;
                for range in reqs {
                    if !app_identity_crypto::npm_satisfies(ver, range)? {
                        satisfies = false;
                        break;
                    }
                }
                if satisfies {
                    return Ok(Some(row.entry.app_id.clone()));
                }
            }
        }
        Ok(None)
    }

    fn push_incompatible_details(&self, missing: &BTreeSet<String>, details: &mut Vec<String>) {
        for app in missing {
            if self.incompatible_any.contains(app) {
                details.push(super::super::super::incompatible_app_error(app));
            }
        }
    }
}

pub(in super::super::super) fn explain(
    unavailable: &BTreeMap<String, String>,
    compat: &CompatibilityTracker,
    missing: &BTreeSet<String>,
    env_override: Option<Environment>,
    error: String,
) -> String {
    let env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    let mut details: Vec<String> = unavailable
        .iter()
        .map(|(app, reason)| {
            format!("Catalogue for '{app}' is unavailable: {reason}. As its owner, run 'lastdb app show {app} --env {env} --save' to save a supported locator; the installed app was retained.")
        })
        .collect();
    compat.push_incompatible_details(missing, &mut details);
    if details.is_empty() {
        error
    } else {
        format!("{error}\n{}", details.join("\n"))
    }
}

fn cmp_versions(left: &str, right: &str) -> std::cmp::Ordering {
    app_identity_crypto::compare_versions(left, right).unwrap_or_else(|_| left.cmp(right))
}

/// Detect requested apps where a newer eligible release exists on the target channel
/// but was held back by dependency constraints (for example, an installed dependent's range).
pub(in super::super::super) fn collect_held_back(
    req: &super::super::ResolveRequest<'_>,
    default_channel: &str,
    selected: &[Resolution],
    candidates: &[Resolution],
    installed: &BTreeMap<String, InstallReceipt>,
) -> BTreeMap<String, super::super::super::lifecycle::HeldBack> {
    let selected_map: BTreeMap<&str, &Resolution> = selected
        .iter()
        .map(|row| (row.entry.app_id.as_str(), row))
        .collect();
    let mut effective_entries: BTreeMap<&str, ListEntry> = BTreeMap::new();
    for (app, receipt) in installed {
        effective_entries.insert(app.as_str(), receipt.entry());
    }
    for row in selected {
        effective_entries.insert(row.entry.app_id.as_str(), row.entry.clone());
    }
    let mut held = BTreeMap::new();
    for app in req.requested {
        let Some(chosen) = selected_map.get(app.as_str()) else {
            continue;
        };
        let target_channel = req
            .root_channels
            .get(app)
            .map_or(default_channel, String::as_str);
        let Some(newer) = candidates
            .iter()
            .filter(|row| {
                row.entry.app_id == *app
                    && row.entry.channel == target_channel
                    && cmp_versions(&row.entry.app_version, &chosen.entry.app_version).is_gt()
            })
            .max_by(|left, right| cmp_versions(&left.entry.app_version, &right.entry.app_version))
        else {
            continue;
        };
        let rollback = super::super::rollback_hold::reason(&newer.entry);
        let after_rollback = rollback.is_some();
        let mut blockers: Vec<String> = rollback.into_iter().collect();
        for (parent, entry) in &effective_entries {
            if *parent == app.as_str() {
                continue;
            }
            for (dep, range) in entry.dependency_requirements().unwrap_or_default() {
                if dep == *app
                    && !app_identity_crypto::npm_satisfies(&newer.entry.app_version, &range)
                        .unwrap_or(false)
                {
                    blockers.push(format!("{parent} requires {app} {range}"));
                }
            }
        }
        if blockers.is_empty() {
            for (dep, range) in newer.entry.dependency_requirements().unwrap_or_default() {
                if req.excluded.contains(&dep) {
                    blockers.push(format!(
                        "{app} {} requires {dep} {range} (excluded by --exclude-app)",
                        newer.entry.app_version
                    ));
                } else if effective_entries
                    .get(dep.as_str())
                    .is_some_and(|dep_entry| {
                        !app_identity_crypto::npm_satisfies(&dep_entry.app_version, &range)
                            .unwrap_or(false)
                    })
                {
                    blockers.push(format!(
                        "{app} {} requires {dep} {range}",
                        newer.entry.app_version
                    ));
                }
            }
        }
        held.insert(
            app.clone(),
            super::super::super::lifecycle::HeldBack {
                version: newer.entry.app_version.clone(),
                channel: target_channel.to_owned(),
                blockers,
                after_rollback,
            },
        );
    }
    held
}
