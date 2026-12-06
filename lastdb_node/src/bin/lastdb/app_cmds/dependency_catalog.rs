//! Candidate deduplication, symmetric immutability validation, and post-approval revalidation.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use app_identity_crypto::{DependencyDeclaration, DependencyRequirements};
use lastdb_node::profile::endpoints::Environment;

use super::{load_catalog, Catalog, CatalogSource, Scope};
use crate::app_registry_index::{self as registry, managed::ManagedReceipt, Resolution};

#[derive(Default)]
pub(super) struct CompatibilityTracker {
    verified_current: BTreeSet<(String, String)>,
    verified_versions: BTreeSet<(String, String, String)>,
    incompatible_current: BTreeSet<(String, String)>,
    incompatible_versions: BTreeMap<(String, String), Vec<Option<String>>>,
    incompatible_any: BTreeSet<String>,
}

impl CompatibilityTracker {
    pub(super) fn record(&mut self, catalog: &Catalog) {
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
        for inc in &catalog.incompatible {
            self.incompatible_any.insert(inc.app_id.clone());
            if inc.in_apps {
                self.incompatible_current
                    .insert((inc.app_id.clone(), channel.clone()));
            }
            let versions = self
                .incompatible_versions
                .entry((inc.app_id.clone(), channel.clone()))
                .or_default();
            if !versions.contains(&inc.app_version) {
                versions.push(inc.app_version.clone());
            }
        }
    }

    pub(super) fn record_incompatible_app(&mut self, app_id: &str, channel: &str) {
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

    pub(super) fn incompatible_requested<'a>(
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
    pub(super) fn incompatible_selected(
        &self,
        selected: &[Resolution],
        installed: &BTreeMap<String, ManagedReceipt>,
    ) -> Result<Option<String>, String> {
        let selected_ids: BTreeSet<&str> = selected
            .iter()
            .map(|row| row.entry.app_id.as_str())
            .collect();
        let mut constraints: BTreeMap<String, Vec<(String, bool)>> = BTreeMap::new();
        for entry in selected.iter().map(|row| &row.entry).chain(
            installed
                .iter()
                .filter(|(app, _)| !selected_ids.contains(app.as_str()))
                .map(|(_, receipt)| &receipt.listing),
        ) {
            let legacy = matches!(
                entry.dependencies,
                Some(app_identity_crypto::Dependencies::Legacy(_))
            );
            for (dep, range) in entry.dependency_requirements()? {
                constraints.entry(dep).or_default().push((range, legacy));
            }
        }
        for row in selected {
            let unchanged_installed = installed.get(&row.entry.app_id).is_some_and(|prior| {
                prior.sha == row.entry.sha
                    && prior.version == row.entry.app_version
                    && prior.channel == row.entry.channel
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
                for (range, legacy) in reqs {
                    if !app_identity_crypto::dependency_satisfies(ver, range, *legacy)? {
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
                details.push(super::super::incompatible_app_error(app));
            }
        }
    }
}

pub(super) fn explain(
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

/// Recheck only the exact selected catalogue sources after plan approval.
pub fn revalidate(
    home: &Path,
    source: &CatalogSource,
    selected: &[Resolution],
) -> Result<(), String> {
    let mut scope = Scope::new(home, source)?;
    scope.fresh = true;
    for row in selected {
        let suffix = format!("/{}/api/{}.json", row.entry.channel, row.entry.api_version);
        let index = row
            .raw_base
            .clone()
            .unwrap_or_else(|| row.index.trim_end_matches(&suffix).to_owned());
        if scope
            .include(Some(&index), &row.entry.channel, false)?
            .is_some()
        {
            return Err(format!(
                "selected catalogue for '{}' could not be read or verified; nothing was changed",
                row.entry.app_id
            ));
        }
    }
    if selected.iter().any(|row| {
        !scope
            .rows
            .iter()
            .any(|fresh| fresh.entry == row.entry && same_source(fresh, row))
    }) {
        return Err("registry release eligibility changed after approval; resolve and approve the new plan; nothing was changed".into());
    }
    Ok(())
}

fn same_source(left: &Resolution, right: &Resolution) -> bool {
    left.trust == right.trust
        && match (&left.raw_base, &right.raw_base) {
            (Some(left), Some(right)) => left == right,
            (None, None) => left.index == right.index,
            _ => false,
        }
}

pub(super) fn append_candidates(
    rows: &mut Vec<Resolution>,
    compat: &mut CompatibilityTracker,
    catalog: Catalog,
    outbox: u32,
) -> Result<(), String> {
    compat.record(&catalog);
    let Catalog {
        list,
        location,
        trust,
        ..
    } = catalog;
    let raw_base = location.raw_url_base().map(str::to_owned);
    for entry in list.apps.into_iter().chain(list.releases) {
        if entry
            .outbox_format_version
            .is_some_and(|version| version != outbox)
        {
            continue;
        }
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(app_identity_crypto::Dependencies::is_versioned);
        let conflicts = rows.iter().any(|old| {
            if old.entry.app_id != entry.app_id || old.entry.app_version != entry.app_version {
                return false;
            }
            let either_versioned = versioned
                || old
                    .entry
                    .dependencies
                    .as_ref()
                    .is_some_and(app_identity_crypto::Dependencies::is_versioned);
            either_versioned
                && (old.entry.source != entry.source
                    || old.entry.sha != entry.sha
                    || old.entry.publisher_key != entry.publisher_key)
        });
        if conflicts {
            return Err(format!(
                "registry disagrees on immutable release {} {}",
                entry.app_id, entry.app_version
            ));
        }
        let index = location.describe_interface(&entry.channel, entry.api_version);
        let tarball = list
            .tarballs
            .get(&app_identity_crypto::tarball_key(&entry.app_id, &entry.sha))
            .cloned();
        if let Some(meta) = &tarball {
            if meta.publisher_key != entry.publisher_key {
                return Err(format!(
                    "tarball publisher key does not match release entry for {}",
                    entry.app_id
                ));
            }
        }
        if rows.iter().any(|row| {
            row.entry == entry
                && row.index == index
                && row.raw_base == raw_base
                && row.trust == trust
        }) {
            continue;
        }
        rows.push(Resolution {
            index,
            raw_base: raw_base.clone(),
            entry,
            trust: trust.clone(),
            tarball,
        });
    }
    Ok(())
}

/// An explicit index permits retaining an installed dependency, not discovering
/// replacements at its source. Admit only the freshly eligible exact declaration.
pub(super) fn retain_installed(
    scope: &mut Scope<'_>,
    receipt: &ManagedReceipt,
) -> Result<Option<&'static str>, String> {
    if receipt.app_id != receipt.listing.app_id
        || receipt.sha != receipt.listing.sha
        || receipt.version != receipt.listing.app_version
        || receipt.channel != receipt.listing.channel
        || receipt.publisher != receipt.listing.publisher_key
    {
        return Err("the installed dependency receipt has inconsistent release identity".into());
    }
    let Ok(location) = registry::IndexLocation::resolve(Some(&receipt.index), scope.env) else {
        return Ok(Some(
            "the installed dependency source configuration is unsupported",
        ));
    };
    let target = scope.env.unwrap_or_else(Environment::from_env_or_prod);
    if location
        .raw_url_base()
        .and_then(lastdb_node::profile::endpoints::environment_for_registry_index_url)
        .is_some_and(|env| env != target)
    {
        return Ok(Some(
            "the installed dependency source belongs to another environment",
        ));
    }
    let Ok(mut catalog) = load_catalog(
        scope.home,
        Some(&receipt.channel),
        Some(&receipt.index),
        scope.env,
        None,
        true,
    ) else {
        return Ok(Some(
            "the installed dependency source could not be freshly read or verified",
        ));
    };
    if catalog.trust != receipt.trust || !catalog.trust.starts_with("pinned:") {
        return Ok(Some(
            "the installed dependency source no longer has the recorded pinned trust",
        ));
    }
    catalog.list.apps.retain(|entry| entry == &receipt.listing);
    catalog
        .list
        .releases
        .retain(|entry| entry == &receipt.listing);
    catalog
        .incompatible
        .retain(|inc| inc.app_id == receipt.app_id);
    if catalog.list.apps.is_empty() && catalog.list.releases.is_empty() {
        if catalog.has_incompatible_app(&receipt.app_id) {
            scope
                .compat
                .record_incompatible_app(&receipt.app_id, &receipt.channel);
        }
        return Ok(Some(
            "the exact installed dependency is no longer eligible at its recorded source",
        ));
    }
    append_candidates(&mut scope.rows, &mut scope.compat, catalog, scope.outbox)?;
    Ok(None)
}

pub(super) fn is_private_receipt(
    receipt: &crate::app_registry_index::managed::ManagedReceipt,
) -> bool {
    let idx = receipt.index.trim();
    idx.starts_with("lastsecrets://")
        || idx == "private"
        || idx.starts_with("private:")
        || lastdb_node::profile::endpoints::private_list_prefix_for(idx).is_some()
        || receipt.listing.audience.as_deref() == Some("private")
}
