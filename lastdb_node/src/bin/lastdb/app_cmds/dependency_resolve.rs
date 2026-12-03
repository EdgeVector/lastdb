//! Resolve one active version per app, preserving already compatible dependencies.

use std::collections::{BTreeMap, BTreeSet};

use crate::app_registry_index::{managed::ManagedReceipt, ListEntry, Resolution};
use app_identity_crypto::DependencyRequirements;

type Selected = BTreeMap<String, Resolution>;
type Requirements = BTreeMap<String, Vec<(String, String)>>;

pub(super) fn resolve(
    installed: &BTreeMap<String, ManagedReceipt>,
    available: Vec<Resolution>,
    requested: &[String],
    channel: &str,
) -> Result<Vec<Resolution>, String> {
    let mut candidates = BTreeMap::<String, Vec<Resolution>>::new();
    for row in available {
        candidates
            .entry(row.entry.app_id.clone())
            .or_default()
            .push(row);
    }
    for rows in candidates.values_mut() {
        rows.sort_by_key(|row| std::cmp::Reverse(version(&row.entry)));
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
                    })
                })
                .cloned()
                .unwrap_or_else(|| receipt_resolution(r));
            (app.clone(), current)
        })
        .collect();
    let roots: BTreeSet<_> = requested.iter().cloned().collect();
    for app in requested {
        let row = candidates
            .get(app)
            .and_then(|rows| rows.iter().find(|row| row.entry.channel == channel))
            .ok_or_else(|| {
                format!("no eligible signed release of '{app}' in the selected registry")
            })?;
        if let Some(prior) = installed.get(app) {
            if version(&row.entry) < version(&prior.listing) {
                return Err(format!(
                    "installing '{app}' would downgrade {}; choose a compatible release explicitly",
                    prior.version
                ));
            }
        }
        selected.insert(app.clone(), row.clone());
    }
    let mut attempts = 0;
    let solved = search(
        selected,
        &candidates,
        installed,
        &roots,
        channel,
        &mut attempts,
    )?;
    let mut ordered = Vec::new();
    let mut done = BTreeSet::new();
    let mut stack = Vec::new();
    for app in requested {
        visit(app, &solved, &mut done, &mut stack, &mut ordered)?;
    }
    Ok(ordered)
}

fn receipt_resolution(receipt: &ManagedReceipt) -> Resolution {
    Resolution {
        entry: receipt.listing.clone(),
        index: receipt.index.clone(),
        raw_base: None,
        trust: receipt.trust.clone(),
    }
}

fn version(entry: &ListEntry) -> Option<semver::Version> {
    semver::Version::parse(&entry.app_version).ok()
}

fn requirements(selected: &Selected, roots: &BTreeSet<String>) -> Result<Requirements, String> {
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
    let mut requirements = Requirements::new();
    for (app, row) in selected {
        for (dependency, range) in row.entry.dependency_requirements()? {
            if reachable.contains(&dependency) {
                requirements
                    .entry(dependency)
                    .or_default()
                    .push((app.clone(), range));
            }
        }
    }
    Ok(requirements)
}

fn matches(entry: &ListEntry, requirements: &[(String, String)]) -> Result<bool, String> {
    for (_, range) in requirements {
        if !app_identity_crypto::npm_satisfies(&entry.app_version, range)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn search(
    selected: Selected,
    candidates: &BTreeMap<String, Vec<Resolution>>,
    installed: &BTreeMap<String, ManagedReceipt>,
    roots: &BTreeSet<String>,
    channel: &str,
    attempts: &mut usize,
) -> Result<Selected, String> {
    *attempts += 1;
    if *attempts > 4096 {
        return Err(
            "dependency resolution exceeded 4096 choices; narrow the declared version ranges"
                .into(),
        );
    }
    let requirements = requirements(&selected, roots)?;
    let mut unsatisfied = None;
    for (app, constraints) in &requirements {
        let eligible = selected.get(app).is_some_and(|row| {
            candidates.get(app).is_some_and(|rows| {
                rows.iter().any(|available| {
                    available.entry.sha == row.entry.sha
                        && available.entry.app_version == row.entry.app_version
                        && available.entry.source == row.entry.source
                        && available.entry.publisher_key == row.entry.publisher_key
                        && available.entry.channel == row.entry.channel
                })
            })
        });
        if !eligible
            || selected
                .get(app)
                .is_none_or(|row| !matches(&row.entry, constraints).unwrap_or(false))
        {
            unsatisfied = Some((app, constraints));
            break;
        }
    }
    let Some((app, constraints)) = unsatisfied else {
        return Ok(selected);
    };
    let conflict = || {
        let reasons = constraints
            .iter()
            .map(|(parent, range)| format!("{parent} requires {app} {range}"))
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "no compatible dependency solution: {reasons}; no eligible release preserves the installed channel, publisher and version floor"
        )
    };
    if roots.contains(app) {
        return Err(conflict());
    }
    let options: &[Resolution] = candidates.get(app).map_or(&[], Vec::as_slice);
    let mut last_error = conflict();
    for row in options {
        if !matches(&row.entry, constraints)? || !permitted(row, installed.get(app), channel) {
            continue;
        }
        if selected.get(app).is_some_and(|r| {
            r.entry.sha == row.entry.sha && r.entry.api_version == row.entry.api_version
        }) {
            continue;
        }
        let mut next = selected.clone();
        next.insert(app.clone(), row.clone());
        match search(next, candidates, installed, roots, channel, attempts) {
            Ok(solution) => return Ok(solution),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

fn permitted(row: &Resolution, installed: Option<&ManagedReceipt>, channel: &str) -> bool {
    installed.map_or_else(
        || row.entry.channel == channel,
        |prior| {
            row.entry.channel == prior.channel
                && row.entry.publisher_key == prior.publisher
                && version(&row.entry) >= version(&prior.listing)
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
