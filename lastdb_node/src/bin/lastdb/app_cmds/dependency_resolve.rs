//! Resolve one active version per app, preserving already compatible dependencies.

use std::collections::{BTreeMap, BTreeSet};

use crate::app_registry_index::{managed::ManagedReceipt, ListEntry, Resolution};
use app_identity_crypto::DependencyRequirements;

#[path = "dependency_search.rs"]
mod search;

pub(super) struct ResolveOptions<'a> {
    pub channel: &'a str,
    pub root_channels: &'a BTreeMap<String, String>,
    pub flexible_roots: bool,
    pub revoked_installed: &'a BTreeSet<String>,
}

#[derive(Clone)]
pub(super) struct Constraint {
    pub parent: String,
    pub range: String,
    pub legacy: bool,
}

type Selected = BTreeMap<String, Resolution>;
type Requirements = BTreeMap<String, Vec<Constraint>>;

pub(super) fn resolve(
    installed: &BTreeMap<String, ManagedReceipt>,
    available: Vec<Resolution>,
    requested: &[String],
    opts: &ResolveOptions<'_>,
    excluded: &BTreeSet<String>,
    missing: &mut BTreeSet<String>,
) -> Result<Vec<Resolution>, String> {
    let mut candidates = BTreeMap::<String, Vec<Resolution>>::new();
    for row in available {
        if excluded.contains(&row.entry.app_id) {
            continue;
        }
        candidates
            .entry(row.entry.app_id.clone())
            .or_default()
            .push(row);
    }
    for rows in candidates.values_mut() {
        rows.sort_by(|left, right| cmp_entry_version(&right.entry, &left.entry));
    }
    let mut selected: Selected = installed
        .iter()
        .map(|(app, r)| {
            let current = candidates
                .get(app)
                .and_then(|rows| {
                    rows.iter().find(|row| {
                        row.entry.sha == r.sha
                            && row.entry.app_version == r.version
                            && row.entry.source == r.listing.source
                            && row.entry.publisher_key == r.publisher
                            && row.entry.channel == r.channel
                            && row.entry.access == r.listing.access
                            && row.entry.dependency_requirements().ok()
                                == r.listing.dependency_requirements().ok()
                    })
                })
                .cloned()
                .unwrap_or_else(|| receipt_resolution(r));
            (app.clone(), current)
        })
        .collect();
    let roots: BTreeSet<_> = requested.iter().cloned().collect();
    for app in requested {
        let target_channel = root_channel(app, opts);
        let row = candidates
            .get(app)
            .and_then(|rows| rows.iter().find(|row| row.entry.channel == target_channel))
            .ok_or_else(|| {
                missing.insert(app.clone());
                format!("no eligible signed release of '{app}' in the selected registry")
            })?;
        if let Some(prior) = installed.get(app) {
            if !opts.revoked_installed.contains(app)
                && cmp_entry_version(&row.entry, &prior.listing).is_lt()
            {
                missing.insert(app.clone());
                return Err(format!(
                    "installing '{app}' would downgrade {}; choose a compatible release explicitly",
                    prior.version
                ));
            }
        }
        selected.insert(app.clone(), row.clone());
    }
    let solved = search::resolve(selected, &candidates, installed, &roots, opts, missing)?;
    let mut ordered = Vec::new();
    let mut done = BTreeSet::new();
    let mut stack = Vec::new();
    for app in requested {
        visit(app, &solved, &mut done, &mut stack, &mut ordered)?;
    }
    Ok(ordered)
}

fn root_channel<'a>(app: &str, opts: &'a ResolveOptions<'a>) -> &'a str {
    opts.root_channels
        .get(app)
        .map_or(opts.channel, String::as_str)
}

fn receipt_resolution(receipt: &ManagedReceipt) -> Resolution {
    Resolution {
        entry: receipt.listing.clone(),
        index: receipt.index.clone(),
        raw_base: None,
        trust: receipt.trust.clone(),
        tarball: None,
        key_rotations: Vec::new(),
        revocations: Vec::new(),
    }
}

fn cmp_entry_version(left: &ListEntry, right: &ListEntry) -> std::cmp::Ordering {
    app_identity_crypto::compare_versions(&left.app_version, &right.app_version)
        .unwrap_or_else(|_| left.app_version.cmp(&right.app_version))
}

fn reachable(selected: &Selected, roots: &BTreeSet<String>) -> Result<BTreeSet<String>, String> {
    let mut reachable = roots.clone();
    let mut pending: Vec<_> = roots.iter().cloned().collect();
    while let Some(app) = pending.pop() {
        if let Some(row) = selected.get(&app) {
            for dependency in row.entry.dependency_requirements()?.keys() {
                if reachable.insert(dependency.clone()) {
                    pending.push(dependency.clone());
                }
            }
        }
    }
    Ok(reachable)
}

fn requirements(selected: &Selected, roots: &BTreeSet<String>) -> Result<Requirements, String> {
    let reachable = reachable(selected, roots)?;
    let mut requirements = Requirements::new();
    for (app, row) in selected {
        let legacy = matches!(
            row.entry.dependencies,
            Some(app_identity_crypto::Dependencies::Legacy(_))
        );
        for (dependency, range) in row.entry.dependency_requirements()? {
            if reachable.contains(&dependency) {
                requirements
                    .entry(dependency)
                    .or_default()
                    .push(Constraint {
                        parent: app.clone(),
                        range,
                        legacy,
                    });
            }
        }
    }
    Ok(requirements)
}

fn matches(entry: &ListEntry, requirements: &[Constraint]) -> Result<bool, String> {
    for constraint in requirements {
        if !app_identity_crypto::dependency_satisfies(
            &entry.app_version,
            &constraint.range,
            constraint.legacy,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn permitted_for(
    app: &str,
    row: &Resolution,
    installed: Option<&ManagedReceipt>,
    roots: &BTreeSet<String>,
    opts: &ResolveOptions<'_>,
    parent_channels: &BTreeSet<&str>,
) -> bool {
    let allow_downgrade = opts.revoked_installed.contains(app);
    if roots.contains(app) {
        let channel = root_channel(app, opts);
        return row.entry.channel == channel
            && (allow_downgrade
                || installed
                    .is_none_or(|prior| !cmp_entry_version(&row.entry, &prior.listing).is_lt()));
    }
    installed.map_or_else(
        || {
            if !opts.root_channels.is_empty() && !parent_channels.is_empty() {
                parent_channels.contains(row.entry.channel.as_str())
            } else {
                row.entry.channel == opts.channel
            }
        },
        |prior| {
            row.entry.channel == prior.channel
                && crate::app_registry_index::check_publisher(Some(prior), row, None).is_ok()
                && (allow_downgrade || !cmp_entry_version(&row.entry, &prior.listing).is_lt())
        },
    )
}

fn visit(
    app: &str,
    selected: &Selected,
    done: &mut BTreeSet<String>,
    stack: &mut Vec<String>,
    out: &mut Vec<Resolution>,
) -> Result<(), String> {
    if done.contains(app) {
        return Ok(());
    }
    if let Some(start) = stack.iter().position(|name| name == app) {
        let mut cycle = stack[start..].to_vec();
        cycle.push(app.to_owned());
        return Err(format!("dependency cycle: {}", cycle.join(" -> ")));
    }
    let row = selected
        .get(app)
        .ok_or_else(|| format!("dependency '{app}' has no selected release"))?;
    stack.push(app.to_owned());
    for dependency in row.entry.dependency_requirements()?.keys() {
        visit(dependency, selected, done, stack, out)?;
    }
    stack.pop();
    done.insert(app.to_owned());
    out.push(row.clone());
    Ok(())
}
