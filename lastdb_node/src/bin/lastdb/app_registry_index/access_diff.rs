//! Plain-words view of the LastDB access an app listing declares, and the
//! difference between an installed receipt's access and a newer listing's.
//!
//! This module only describes access. Only a first install asks for consent;
//! an installed app's access changes apply with its upgrade.

use std::collections::BTreeMap;

use app_identity_crypto::{Access, SchemaSet};
use serde::{Deserialize, Serialize};

/// More schemas than this are grouped by prefix in the human summary.
const GROUP_ABOVE: usize = 8;

/// Added, removed and changed names of one access list.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ListDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    /// Same schema name with a different definition hash.
    pub changed: Vec<String>,
}

impl ListDiff {
    fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty()
    }
}

/// The access difference between an installed receipt and a listing.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AccessDiff {
    /// True when no access was recorded before (a first install).
    pub first_install: bool,
    pub unchanged: bool,
    pub read: ListDiff,
    pub write: ListDiff,
    pub extensions: ListDiff,
}

/// A schema set as name -> definition hash. `"*"` has no hash.
fn entries(set: &SchemaSet) -> BTreeMap<&str, &str> {
    match set {
        SchemaSet::Named(map) => map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect(),
        SchemaSet::All(marker) => BTreeMap::from([(marker.as_str(), "")]),
    }
}

fn diff_maps(prior: &BTreeMap<&str, &str>, next: &BTreeMap<&str, &str>) -> ListDiff {
    let mut out = ListDiff::default();
    for (name, hash) in next {
        match prior.get(name) {
            None => out.added.push((*name).to_owned()),
            Some(old) if old != hash => out.changed.push((*name).to_owned()),
            Some(_) => {}
        }
    }
    out.removed = prior
        .keys()
        .filter(|name| !next.contains_key(*name))
        .map(|name| (*name).to_owned())
        .collect();
    out
}

#[must_use]
pub(crate) fn diff(prior: Option<&Access>, next: Option<&Access>) -> AccessDiff {
    let empty = Access::default();
    let next_access = next.unwrap_or(&empty);
    let prior_access = prior.unwrap_or(&empty);
    let ext = |a: &Access| -> BTreeMap<String, ()> {
        a.extensions.iter().map(|e| (e.clone(), ())).collect()
    };
    let (pe, ne) = (ext(prior_access), ext(next_access));
    let extensions = ListDiff {
        added: ne
            .keys()
            .filter(|e| !pe.contains_key(*e))
            .cloned()
            .collect(),
        removed: pe
            .keys()
            .filter(|e| !ne.contains_key(*e))
            .cloned()
            .collect(),
        changed: Vec::new(),
    };
    let read = diff_maps(&entries(&prior_access.read), &entries(&next_access.read));
    let write = diff_maps(&entries(&prior_access.write), &entries(&next_access.write));
    AccessDiff {
        first_install: prior.is_none(),
        unchanged: read.is_empty() && write.is_empty() && extensions.is_empty(),
        read,
        write,
        extensions,
    }
}

/// `brain/Decision` -> (`brain`, `Decision`). A name with no `/` has no prefix.
fn split_prefix(name: &str) -> (&str, &str) {
    name.split_once('/').unwrap_or(("", name))
}

fn schema_list(verb: &str, set: &SchemaSet) -> Vec<String> {
    let names: Vec<&str> = match set {
        SchemaSet::All(_) => {
            return vec![format!("can {verb}: every schema in the database ('*')")];
        }
        SchemaSet::Named(map) => map.keys().map(String::as_str).collect(),
    };
    if names.is_empty() {
        return vec![format!("can {verb}: no schemas")];
    }
    let count = names.len();
    if count <= GROUP_ABOVE {
        return vec![format!(
            "can {verb}: {} ({count} schemas)",
            names.join(", ")
        )];
    }
    let mut groups: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for name in &names {
        let (prefix, rest) = split_prefix(name);
        groups.entry(prefix).or_default().push(rest);
    }
    let mut lines = vec![format!(
        "can {verb}: {count} schemas in {} groups",
        groups.len()
    )];
    for (prefix, rest) in groups {
        let label = if prefix.is_empty() {
            "(no prefix)"
        } else {
            prefix
        };
        lines.push(format!("  {label} ({}): {}", rest.len(), rest.join(", ")));
    }
    lines
}

/// Lines that say what an app can read, write and extend, in plain words.
#[must_use]
pub(crate) fn summary_lines(access: &Access) -> Vec<String> {
    let mut lines = schema_list("read", &access.read);
    lines.extend(schema_list("write", &access.write));
    if access.extensions.is_empty() {
        lines.push("extensions: none".to_owned());
    } else {
        lines.push(format!("extensions: {}", access.extensions.join(", ")));
    }
    lines
}

/// Lines for an upgrade: what is new, removed or redefined.
#[must_use]
pub(crate) fn diff_lines(diff: &AccessDiff) -> Vec<String> {
    if diff.unchanged {
        return vec!["access unchanged".to_owned()];
    }
    let mut lines = Vec::new();
    for (scope, list) in [
        ("read", &diff.read),
        ("write", &diff.write),
        ("extension", &diff.extensions),
    ] {
        if !list.added.is_empty() {
            lines.push(format!("new access ({scope}): {}", list.added.join(", ")));
        }
        if !list.removed.is_empty() {
            lines.push(format!(
                "removed access ({scope}): {}",
                list.removed.join(", ")
            ));
        }
        if !list.changed.is_empty() {
            lines.push(format!(
                "changed schema definition ({scope}): {}",
                list.changed.join(", ")
            ));
        }
    }
    lines
}

/// The text printed before consent for one app: a first install lists what the
/// app can reach, an upgrade lists the difference from the receipt.
#[must_use]
pub(crate) fn preview_lines(prior: Option<&Access>, next: Option<&Access>) -> Vec<String> {
    match (prior, next) {
        (_, None) => vec!["access: none declared".to_owned()],
        (None, Some(next)) => summary_lines(next),
        (Some(_), Some(_)) => diff_lines(&diff(prior, next)),
    }
}
