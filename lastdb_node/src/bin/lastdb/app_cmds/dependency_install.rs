//! One dependency-aware path for requested installs and registry upgrades.

use std::collections::BTreeSet;
use std::io::{self, IsTerminal, Write};
use std::path::Path;

use serde_json::{json, Value};

use super::{catalog_candidates, dependency_resolve, print_pretty_json, CatalogSource};
use crate::app_registry_index::{
    dependency_state, dependency_transaction as transaction, managed as host,
};

#[derive(Clone, Copy)]
pub(super) struct Consent<'a> {
    pub install: bool,
    pub publisher: Option<&'a str>,
    pub dependency_plan: Option<&'a str>,
    pub json: bool,
}

pub(super) fn install(
    home: &Path,
    consent: Consent<'_>,
    inactive: bool,
    ids: &[String],
    source: &CatalogSource,
) -> Result<Vec<host::ManagedReceipt>, String> {
    super::lifecycle::one_app_for_publisher(consent.publisher, ids.len())?;
    let _lock = dependency_state::lock()?;
    transaction::recover(home)?;
    let installed = dependency_state::installed()?;
    let candidates = catalog_candidates::resolution_candidates(home, source)?;
    let selected = dependency_resolve::resolve(&installed, candidates, ids)?;
    let roots: BTreeSet<_> = ids.iter().cloned().collect();
    let mut prepared = Vec::new();
    let mut unchanged = Vec::new();
    for row in &selected {
        let prior = installed.get(&row.entry.app_id);
        let target_inactive = if roots.contains(&row.entry.app_id) {
            inactive
        } else if inactive {
            prior.is_none_or(|prior| prior.inactive)
        } else {
            false
        };
        if let Some(prior) = prior.filter(|p| {
            p.sha == row.entry.sha
                && p.inactive == target_inactive
                && p.publisher == row.entry.publisher_key
        }) {
            host::verify(
                &host::app_root(&prior.app_id)?,
                (!prior.inactive).then_some(home),
                prior,
            )?;
            unchanged.push(prior.clone());
            continue;
        }
        let publisher = roots
            .contains(&row.entry.app_id)
            .then_some(consent.publisher)
            .flatten();
        prepared.push(transaction::prepare(
            row.clone(),
            target_inactive,
            prior.cloned(),
            publisher,
        )?);
    }
    let (document, hash) = transaction::plan_document(&prepared, &selected, &installed, &roots)?;
    let accepted = approve(&document, &hash, &prepared, &roots, &consent)?;
    if serde_json::to_value(dependency_state::installed()?).map_err(|e| e.to_string())?
        != serde_json::to_value(&installed).map_err(|e| e.to_string())?
    {
        return Err(
            "installed app state changed after resolution; resolve and approve the new plan".into(),
        );
    }
    let mut results = transaction::activate_all(&prepared, home, accepted)?;
    for receipt in unchanged {
        if roots.contains(&receipt.app_id) {
            results.push(host::install(
                &selected
                    .iter()
                    .find(|r| r.entry.app_id == receipt.app_id)
                    .ok_or("selected app disappeared")?,
                home,
                accepted,
                receipt.inactive,
                consent.publisher,
            )?);
        }
    }
    Ok(results)
}

fn approve(
    document: &Value,
    hash: &str,
    prepared: &[transaction::Prepared],
    roots: &BTreeSet<String>,
    consent: &Consent<'_>,
) -> Result<bool, String> {
    let upgrades: Vec<_> = prepared
        .iter()
        .filter(|p| p.prior.is_some() && !roots.contains(&p.row.entry.app_id))
        .collect();
    let needs_install = prepared.iter().any(|p| p.consent_needed) && !consent.install;
    let needs_upgrade = !upgrades.is_empty() && consent.dependency_plan != Some(hash);
    if consent
        .dependency_plan
        .is_some_and(|accepted| accepted != hash)
    {
        print_pretty_json(&json!({"state":"dependency_plan_changed", "plan": document}));
        return Err("the accepted dependency plan does not match; nothing was changed".into());
    }
    if !needs_install && !needs_upgrade {
        return Ok(consent.install);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if !consent.json && !polling && io::stdin().is_terminal() && io::stderr().is_terminal() {
        eprintln!("Proposed app changes:");
        for p in prepared {
            let from = p
                .prior
                .as_ref()
                .map_or("not installed", |r| r.version.as_str());
            eprintln!(
                "  {}: {from} -> {} ({})",
                p.row.entry.app_id, p.row.entry.app_version, p.row.entry.channel
            );
        }
        if needs_install {
            eprintln!(
                "Install instructions: {}",
                serde_json::to_string_pretty(document).map_err(|e| e.to_string())?
            );
        }
        eprint!(
            "{} [y/N] ",
            if needs_upgrade {
                "Upgrade the installed dependencies and apply this plan?"
            } else {
                "Install these apps with these instructions?"
            }
        );
        io::stderr().flush().map_err(|e| e.to_string())?;
        let mut answer = String::new();
        io::stdin()
            .read_line(&mut answer)
            .map_err(|e| e.to_string())?;
        if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            return Ok(true);
        }
        return Err("installation declined; nothing was changed".into());
    }
    let state = if needs_upgrade {
        "needs_dependency_approval"
    } else {
        "needs_install_consent"
    };
    if !polling {
        print_pretty_json(&json!({
        "state": state,
        "plan": document,
        "accept_dependency_plan": if needs_upgrade { Some(hash) } else { None },
        "accept_install_required": needs_install,
        }));
    }
    Err(if needs_upgrade {
        format!("review the plan and repeat with --accept-dependency-plan {hash}; --accept-install alone never approves changing an installed dependency")
    } else {
        "review install instructions and repeat with --accept-install".into()
    })
}
