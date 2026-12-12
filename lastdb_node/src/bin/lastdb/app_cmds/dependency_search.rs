//! Bounded dependency solving, including upgrades of conflicting selected parents.

use std::collections::{BTreeMap, BTreeSet};

use crate::app_registry_index::{managed::ManagedAppReceiptFile, Resolution};

use super::{
    matches, permitted_for, reachable, requirements, Constraint, Requirements, ResolveOptions,
    Selected,
};

const MAX_CHOICES: usize = 4096;
const MAX_DEPTH: usize = 64;

pub(super) fn resolve(
    selected: Selected,
    candidates: &BTreeMap<String, Vec<Resolution>>,
    installed: &BTreeMap<String, ManagedAppReceiptFile>,
    roots: &BTreeSet<String>,
    opts: &ResolveOptions<'_>,
    missing: &mut BTreeSet<String>,
) -> Result<Selected, String> {
    let mut solver = Solver {
        original: selected.clone(),
        candidates,
        installed,
        roots,
        opts,
        visited: BTreeSet::new(),
        choices: 0,
        max_depth_hit: false,
        missing,
    };
    solver.solve(selected, 0)
}

struct Solver<'a> {
    original: Selected,
    candidates: &'a BTreeMap<String, Vec<Resolution>>,
    installed: &'a BTreeMap<String, ManagedAppReceiptFile>,
    roots: &'a BTreeSet<String>,
    opts: &'a ResolveOptions<'a>,
    visited: BTreeSet<String>,
    choices: usize,
    max_depth_hit: bool,
    missing: &'a mut BTreeSet<String>,
}

impl Solver<'_> {
    fn solve(&mut self, mut selected: Selected, depth: usize) -> Result<Selected, String> {
        if depth > MAX_DEPTH {
            self.max_depth_hit = true;
            return Err(format!(
                "dependency resolution exceeded maximum depth of {MAX_DEPTH}; narrow the declared version ranges"
            ));
        }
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
        let direct = if self.roots.contains(app) && !self.opts.flexible_roots {
            None
        } else {
            self.try_versions(&selected, app, constraints, depth)?
        };
        if let Some(solution) = direct {
            return Ok(solution);
        }
        self.missing.insert(app.clone());
        // A selected parent's own version may satisfy its incoming range while
        // contributing the incompatible outgoing range. Try upgrading non-root
        // parents first, then falling back flexible upgrade roots if needed.
        let (non_roots, flex_roots) = repairable_parents(
            app,
            &requirements,
            &needed,
            self.roots,
            self.opts.flexible_roots,
        );
        for parent in non_roots.into_iter().chain(flex_roots) {
            self.missing.insert(parent.clone());
            let parent_constraints = requirements.get(&parent).map_or(&[][..], Vec::as_slice);
            if let Some(solution) =
                self.try_versions(&selected, &parent, parent_constraints, depth)?
            {
                return Ok(solution);
            }
        }
        if self.max_depth_hit {
            return Err(format!(
                "dependency resolution exceeded maximum depth of {MAX_DEPTH}; narrow the declared version ranges"
            ));
        }
        let reasons = constraints
            .iter()
            .map(|c| format!("{} requires {app} {}", c.parent, c.range))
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
        constraints: &[Constraint],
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
        constraints: &[Constraint],
        depth: usize,
    ) -> Result<Option<Selected>, String> {
        let parent_channels: BTreeSet<&str> = constraints
            .iter()
            .filter_map(|c| selected.get(&c.parent).map(|r| r.entry.channel.as_str()))
            .collect();
        let options = self.candidates.get(app).cloned().unwrap_or_default();
        for row in options {
            if selected
                .get(app)
                .is_some_and(|current| current.entry == row.entry)
                || !matches(&row.entry, constraints)?
                || !permitted_for(
                    app,
                    &row,
                    self.installed.get(app),
                    self.roots,
                    self.opts,
                    &parent_channels,
                )
            {
                continue;
            }
            let mut next = selected.clone();
            next.insert(app.to_owned(), row);
            if let Ok(solution) = self.solve(next, depth + 1) {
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
    flexible_roots: bool,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut non_roots = BTreeSet::new();
    let mut flex_roots = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut pending = vec![dependency.to_owned()];
    while let Some(app) = pending.pop() {
        for constraint in requirements.get(&app).map_or(&[][..], Vec::as_slice) {
            let parent = &constraint.parent;
            if !needed.contains(parent) {
                continue;
            }
            if roots.contains(parent) {
                if flexible_roots
                    && flex_roots.insert(parent.clone())
                    && seen.insert(parent.clone())
                {
                    pending.push(parent.clone());
                }
            } else if non_roots.insert(parent.clone()) && seen.insert(parent.clone()) {
                pending.push(parent.clone());
            }
        }
    }
    non_roots.remove(dependency);
    flex_roots.remove(dependency);
    (non_roots, flex_roots)
}
