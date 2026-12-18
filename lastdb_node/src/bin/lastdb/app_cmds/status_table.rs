//! The table that `lastdb app status` prints on a terminal.

use crate::app_registry_index::{self as registry, managed as host};

fn short_sha(sha: &str) -> String {
    sha.chars().take(8).collect()
}

/// The current signed listing key for an installed app: `Ok(None)` when the
/// listing cannot be compared (a local checkout, a private index, no listing).
#[derive(Default)]
pub(super) struct StatusListings {
    lists: std::collections::BTreeMap<String, Result<app_identity_crypto::InterfaceList, String>>,
}

impl StatusListings {
    pub(super) fn current_key(
        &mut self,
        r: &host::InstallReceipt,
    ) -> Result<Option<String>, String> {
        use super::super::advisor::registry::{resolve_environment, RegistryClient};
        if r.is_local_checkout() {
            return Ok(None);
        }
        let env = resolve_environment(None)?;
        let default_index = lastdb_node::profile::endpoints::registry_index_url_for(env);
        if r.index.trim().trim_end_matches('/') != default_index.trim_end_matches('/') {
            return Ok(None);
        }
        let slot = format!("{}/{}", env.as_str(), r.channel.name());
        let list = self
            .lists
            .entry(slot)
            .or_insert_with(|| RegistryClient::new(env, r.channel.name())?.load_list())
            .as_ref()
            .map_err(Clone::clone)?;
        Ok(list
            .apps
            .iter()
            .find(|e| e.app_id == r.app_id && e.api_version == r.listing.api_version)
            .map(|e| e.publisher_key.clone()))
    }
}

pub(super) struct StatusLine {
    cells: [String; 8],
    fix: Option<String>,
}

impl StatusLine {
    pub(super) fn installed(
        app: &str,
        r: &host::InstallReceipt,
        state: &str,
        probe: Option<&str>,
        key: Option<Result<Option<String>, String>>,
    ) -> Self {
        let mut problems = Vec::new();
        if let Some(p) = probe {
            let first = p.lines().next().unwrap_or("probe failed");
            let first = registry::private_lists::redact_locator(first);
            problems.push(format!(
                "probe failed: {}",
                first.chars().take(80).collect::<String>()
            ));
        }
        if state == "inactive" {
            problems.push("inactive".to_owned());
        }
        let mut fix = None;
        match key {
            Some(Ok(Some(new))) if new != r.publisher => {
                problems.push("publisher key changed".to_owned());
                fix = Some(format!("lastdb app upgrade {app} --accept-publisher {new}"));
            }
            Some(Err(_)) => problems.push("registry unreachable".to_owned()),
            _ => {}
        }
        let installed = i64::try_from(r.installed_at_ms)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|at| at.format("%Y-%m-%dT%H:%M").to_string())
            .unwrap_or_default();
        Self {
            cells: [
                app.to_owned(),
                r.app_version.clone(),
                short_sha(&r.sha),
                r.channel.name().to_owned(),
                r.publisher.chars().take(8).collect(),
                r.listing.lastdb_build.clone(),
                installed,
                if problems.is_empty() {
                    "-".to_owned()
                } else {
                    problems.join("; ")
                },
            ],
            fix,
        }
    }

    pub(super) fn missing(app: &str, error: &str) -> Self {
        let dash = || "-".to_owned();
        let first = error.lines().next().unwrap_or("not installed");
        Self {
            cells: [
                app.to_owned(),
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                dash(),
                format!(
                    "not installed: {}",
                    first.chars().take(80).collect::<String>()
                ),
            ],
            fix: None,
        }
    }
}

pub(super) fn print_status_table(lines: &[StatusLine]) {
    if lines.is_empty() {
        println!("no managed apps installed");
        return;
    }
    let head = [
        "APP",
        "VERSION",
        "SHA",
        "CHANNEL",
        "PUBLISHER",
        "LASTDB BUILD",
        "INSTALLED",
        "PROBLEM",
    ];
    let mut widths = head.map(str::len);
    for line in lines {
        for (w, c) in widths.iter_mut().zip(&line.cells) {
            *w = (*w).max(c.chars().count());
        }
    }
    let render = |cells: &[String]| {
        let mut out = String::new();
        for (i, c) in cells.iter().enumerate() {
            if i + 1 == cells.len() {
                out.push_str(c);
            } else {
                out.push_str(&format!("{c:<w$}  ", w = widths[i]));
            }
        }
        out
    };
    println!("{}", render(&head.map(str::to_owned)));
    for line in lines {
        println!("{}", render(&line.cells));
    }
    for line in lines {
        if let Some(fix) = &line.fix {
            println!("fix: {fix}");
        }
    }
}
