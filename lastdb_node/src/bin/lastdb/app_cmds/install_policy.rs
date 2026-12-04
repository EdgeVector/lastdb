//! Caller-supplied app exclusions constrain the complete selected dependency closure.

use std::collections::BTreeSet;

use crate::app_registry_index::{self as registry, Resolution};

pub(super) struct InstallPolicy {
    pub(super) excluded: BTreeSet<String>,
}

impl InstallPolicy {
    pub(super) fn new(excluded: &[String]) -> Result<Self, String> {
        if excluded.iter().any(|app| !registry::valid_app_id(app)) {
            return Err("--exclude-app requires a valid app id".into());
        }
        Ok(Self {
            excluded: excluded.iter().cloned().collect(),
        })
    }

    pub(super) fn check_roots(&self, apps: &[String]) -> Result<(), String> {
        self.check(apps.iter().map(String::as_str))
    }

    pub(super) fn check_selected(&self, rows: &[Resolution]) -> Result<(), String> {
        self.check(rows.iter().map(|row| row.entry.app_id.as_str()))
    }

    fn check<'a>(&self, apps: impl Iterator<Item = &'a str>) -> Result<(), String> {
        let blocked: BTreeSet<_> = apps.filter(|app| self.excluded.contains(*app)).collect();
        if blocked.is_empty() {
            return Ok(());
        }
        Err(format!(
            "install plan selects app(s) excluded by --exclude-app: {}; required dependencies cannot be omitted",
            blocked.into_iter().collect::<Vec<_>>().join(", ")
        ))
    }
}
