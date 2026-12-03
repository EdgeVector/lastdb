//! Bounded dependency solving, including upgrades of conflicting selected parents.

use std::collections::{BTreeMap, BTreeSet};

use crate::app_registry_index::{managed::ManagedReceipt, Resolution};

use super::{matches, permitted, reachable, requirements, Requirements, Selected};

const MAX_CHOICES: usize = 4096;

pub(super) fn resolve(
    selected: Selected,
    candidates: &BTreeMap<String, Vec<Resolution>>,
    installed: &BTreeMap<String, ManagedReceipt>,
    roots: &BTreeSet<String>,
    channel: &str,
    missing: &mut BTreeSet<String>,
) -> Result<Selected, String> {
    let mut solver = Solver {
        original: selected.clone(),
        candidates,
        installed,
        roots,
        channel,
        visited: BTreeSet::new(),
        choices: 0,
        missing,
    };
    solver.solve(selected)
}

struct Solver<'a> {
    original: Selected,
    candidates: &'a BTreeMap<String, Vec<Resolution>>,
    installed: &'a BTreeMap<String, ManagedReceipt>,
    roots: &'a BTreeSet<String>,
    channel: &'a str,
    visited: BTreeSet<String>,
    choices: usize,
    missing: &'a mut BTreeSet<String>,
}

impl Solver<'_> {
    fn solve(&mut self, mut selected: Selected) -> Result<Selected, String> {
        self.choices += 1;
        if self.choices > MAX_CHOICES {
            return Err(
                "dependency resolution exceeded 4096 choices; narrow the declared version ranges"
                    .into(),
            );
        }
        let needed = self.normalize(&mut selected)?;
        let fingerprint = {
            let identities: BTreeMap<_, _> = selected
                .iter()
                .map(|(app, row)| (app, &row.entry))
                .collect();
            let bytes = serde_json::to_vec(&identities).map_err(|e| e.to_string())?;
            fold_db::hex::sha256_hex(&bytes)
        };
        if !self.visited.insert(fingerprint) {
            return Err("dependency selection was already considered".into());
        }
        let requirements = requirements(&selected, self.roots)?;
        let mut unsatisfied = None;
        for (app, constraints) in &requirements {
            if !self.satisfied(&selected, app, constraints)? {
                unsatisfied = Some((app, constraints));
                break;
            }
        }
        let Some((app, constraints)) = unsatisfied else {
            return Ok(selected);
        };
        self.missing.insert(app.clone());
        let direct = if self.roots.contains(app) {
            None
        } else {
            self.try_versions(&selected, app, constraints)?
        };
        if let Some(solution) = direct {
            return Ok(solution);
        }
        // A selected parent's own version may satisfy its incoming range while
        // contributing the incompatible outgoing range. Its eligible upgrade
        // (or an eligible ancestor upgrade) can make the full graph satisfiable.
        for parent in repairable_parents(app, &requirements, &needed, self.roots) {
            self.missing.insert(parent.clone());
            let constraints = requirements.get(&parent).map_or(&[][..], Vec::as_slice);
            if let Some(solution) = self.try_versions(&selected, &parent, constraints)? {
                return Ok(solution);
            }
        }
        let reasons = constraints
            .iter()
            .map(|(parent, range)| format!("{parent} requires {app} {range}"))
            .collect::<Vec<_>>()
            .join("; ");
        Err(format!(
            "no compatible dependency solution: {reasons}; no eligible release preserves the installed channel, publisher and version floor"
        ))
    }

    fn satisfied(
        &self,
        selected: &Selected,
        app: &str,
        constraints: &[(String, String)],
    ) -> Result<bool, String> {
        let Some(row) = selected.get(app) else {
            return Ok(false);
        };
        let eligible = self
            .candidates
            .get(app)
            .is_some_and(|rows| rows.iter().any(|candidate| candidate.entry == row.entry));
        Ok(eligible && matches(&row.entry, constraints)?)
    }

    fn try_versions(
        &mut self,
        selected: &Selected,
        app: &str,
        constraints: &[(String, String)],
    ) -> Result<Option<Selected>, String> {
        let options = self.candidates.get(app).cloned().unwrap_or_default();
        for row in options {
            if selected
                .get(app)
                .is_some_and(|current| current.entry == row.entry)
                || !matches(&row.entry, constraints)?
                || !permitted(&row, self.installed.get(app), self.channel)
            {
                continue;
            }
            let mut next = selected.clone();
            next.insert(app.to_owned(), row);
            if let Ok(solution) = self.solve(next) {
                return Ok(Some(solution));
            }
            if self.choices > MAX_CHOICES {
                return Err("dependency resolution exceeded 4096 choices; narrow the declared version ranges".into());
            }
        }
        Ok(None)
    }

    /// A tentative parent upgrade can stop requiring a newly selected child.
    /// Keep unrelated installed apps at their original versions; discard any
    /// tentative new app that is no longer in the requested dependency closure.
    fn normalize(&self, selected: &mut Selected) -> Result<BTreeSet<String>, String> {
        let needed = reachable(selected, self.roots)?;
        selected.retain(|app, row| {
            if needed.contains(app) {
                true
            } else if let Some(original) = self.original.get(app) {
                *row = original.clone();
                true
            } else {
                false
            }
        });
        Ok(needed)
    }
}

fn repairable_parents(
    dependency: &str,
    requirements: &Requirements,
    needed: &BTreeSet<String>,
    roots: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut parents = BTreeSet::new();
    let mut pending = vec![dependency.to_owned()];
    while let Some(app) = pending.pop() {
        for (parent, _) in requirements.get(&app).map_or(&[][..], Vec::as_slice) {
            if needed.contains(parent) && !roots.contains(parent) && parents.insert(parent.clone())
            {
                pending.push(parent.clone());
            }
        }
    }
    parents.remove(dependency);
    parents
}
