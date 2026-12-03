//! One dependency-aware path for requested installs and registry upgrades.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal, Write};
use std::path::Path;

use app_identity_crypto::DependencyRequirements;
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
    pub report: bool,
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
    let channel = source
        .channel
        .as_deref()
        .unwrap_or(crate::app_registry_index::DEFAULT_CHANNEL);
    let selected = dependency_resolve::resolve(&installed, candidates, ids, channel)?;
    let roots: BTreeSet<_> = ids.iter().cloned().collect();
    let mut approval_roots = roots.clone();
    if std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1") {
        for receipt in installed.values() {
            for dependency in receipt.listing.dependency_requirements()?.keys() {
                approval_roots.remove(dependency);
            }
        }
    }
    let (prepared, unchanged) = prepare_selected(
        home,
        &selected,
        &installed,
        &roots,
        inactive,
        consent.publisher,
    )?;
    let (document, hash) =
        transaction::plan_document(&prepared, &selected, &installed, &approval_roots)?;
    let accepted = approve(&document, &hash, &prepared, &approval_roots, &consent)?;
    if serde_json::to_value(dependency_state::installed()?).map_err(|e| e.to_string())?
        != serde_json::to_value(&installed).map_err(|e| e.to_string())?
    {
        return Err(
            "installed app state changed after resolution; resolve and approve the new plan".into(),
        );
    }
    let eligible = catalog_candidates::resolution_candidates(home, source)?;
    if selected
        .iter()
        .any(|selected| !eligible.iter().any(|row| row.entry == selected.entry))
    {
        return Err("registry release eligibility changed after approval; resolve and approve the new plan; nothing was changed".into());
    }
    let mut results = transaction::activate_all(&prepared, home, accepted)?;
    for receipt in unchanged {
        if roots.contains(&receipt.app_id) {
            results.push(host::install(
                selected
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

type PreparedSet = (Vec<transaction::Prepared>, Vec<host::ManagedReceipt>);

fn prepare_selected(
    home: &Path,
    selected: &[crate::app_registry_index::Resolution],
    installed: &BTreeMap<String, host::ManagedReceipt>,
    roots: &BTreeSet<String>,
    inactive: bool,
    publisher: Option<&str>,
) -> Result<PreparedSet, String> {
    let mut prepared = Vec::new();
    let mut unchanged = Vec::new();
    for row in selected {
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
                && p.version == row.entry.app_version
                && p.listing.source == row.entry.source
                && p.inactive == target_inactive
                && p.publisher == row.entry.publisher_key
                && p.listing.access == row.entry.access
                && p.listing.dependency_requirements().ok()
                    == row.entry.dependency_requirements().ok()
        }) {
            transaction::check_manifest(
                &host::app_root(&prior.app_id)?.join("current/source"),
                &row.entry,
            )?;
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
            .then_some(publisher)
            .flatten();
        prepared.push(transaction::prepare(
            row.clone(),
            target_inactive,
            prior.cloned(),
            publisher,
        )?);
    }
    Ok((prepared, unchanged))
}

pub(super) fn install_command(
    home: &Path,
    (accept_install, publisher, dependency_plan, json): (bool, Option<&str>, Option<&str>, bool),
    inactive: bool,
    ids: &[String],
    source: &CatalogSource,
) -> Result<(), String> {
    let consent = Consent {
        install: accept_install,
        publisher,
        dependency_plan,
        json,
        report: true,
    };
    let receipts = install(home, consent, inactive, ids, source)?;
    print_pretty_json(&receipts);
    host::install_poll()
}

fn approve(
    document: &Value,
    hash: &str,
    prepared: &[transaction::Prepared],
    roots: &BTreeSet<String>,
    consent: &Consent<'_>,
) -> Result<bool, String> {
    let needs_install = prepared.iter().any(|p| p.consent_needed) && !consent.install;
    let needs_upgrade = prepared
        .iter()
        .any(|p| p.prior.is_some() && !roots.contains(&p.row.entry.app_id))
        && consent.dependency_plan != Some(hash);
    if consent
        .dependency_plan
        .is_some_and(|accepted| accepted != hash)
    {
        return Err(report_pending(
            consent.report,
            &json!({"state":"dependency_plan_changed", "plan": document}),
            "the accepted dependency plan does not match; nothing was changed".into(),
        ));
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
    let pending = json!({
    "state": state,
    "plan": document,
    "accept_dependency_plan": if needs_upgrade { Some(hash) } else { None },
    "accept_install_required": needs_install,
    });
    let message = if needs_upgrade {
        format!(
            "review the plan and repeat with --accept-dependency-plan {hash}; --accept-install alone never approves changing an installed dependency"
        )
    } else {
        "review install instructions and repeat with --accept-install".into()
    };
    Err(report_pending(
        consent.report && !polling,
        &pending,
        message,
    ))
}

fn report_pending(report: bool, document: &Value, message: String) -> String {
    if report {
        print_pretty_json(document);
        message
    } else {
        format!("dependency_approval:{document}")
    }
}

pub(super) fn pending_error(error: &str) -> Option<Value> {
    serde_json::from_str(error.strip_prefix("dependency_approval:")?).ok()
}
