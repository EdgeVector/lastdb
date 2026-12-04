//! One dependency-aware path for requested installs and registry upgrades.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal, Write};
use std::path::Path;

use app_identity_crypto::DependencyRequirements;
use serde_json::{json, Value};

use super::{catalog_candidates, install_policy::InstallPolicy, print_pretty_json, CatalogSource};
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
    pub excluded: &'a [String],
}

#[derive(Clone, Copy)]
pub(super) enum TargetInactive {
    Uniform(bool),
    PreserveInstalled,
}

pub(super) fn install(
    home: &Path,
    consent: Consent<'_>,
    inactive: bool,
    ids: &[String],
    source: &CatalogSource,
) -> Result<Vec<host::ManagedReceipt>, String> {
    let empty = BTreeMap::new();
    run_plan(
        home,
        &PlanRequest {
            consent,
            inactive: TargetInactive::Uniform(inactive),
            ids,
            source,
            root_channels: &empty,
            root_indexes: &empty,
            flexible_roots: false,
        },
    )
}

pub(super) fn upgrade(
    home: &Path,
    consent: Consent<'_>,
    ids: &[String],
    source: &CatalogSource,
    root_channels: &BTreeMap<String, String>,
    root_indexes: &BTreeMap<String, String>,
) -> Result<Vec<host::ManagedReceipt>, String> {
    run_plan(
        home,
        &PlanRequest {
            consent,
            inactive: TargetInactive::PreserveInstalled,
            ids,
            source,
            root_channels,
            root_indexes,
            flexible_roots: true,
        },
    )
}

struct PlanRequest<'a> {
    consent: Consent<'a>,
    inactive: TargetInactive,
    ids: &'a [String],
    source: &'a CatalogSource,
    root_channels: &'a BTreeMap<String, String>,
    root_indexes: &'a BTreeMap<String, String>,
    flexible_roots: bool,
}

fn run_plan(home: &Path, req: &PlanRequest<'_>) -> Result<Vec<host::ManagedReceipt>, String> {
    let policy = InstallPolicy::new(req.consent.excluded)?;
    policy.check_roots(req.ids)?;
    super::lifecycle::one_app_for_publisher(req.consent.publisher, req.ids.len())?;
    let _lock = dependency_state::lock()?;
    transaction::recover(home)?;
    let installed = dependency_state::installed()?;
    let resolve_req = catalog_candidates::ResolveRequest {
        source: req.source,
        requested: req.ids,
        root_channels: req.root_channels,
        root_indexes: req.root_indexes,
        flexible_roots: req.flexible_roots,
        excluded: &policy.excluded,
    };
    let selected = catalog_candidates::resolve(home, &resolve_req, &installed)?;
    policy.check_selected(&selected)?;
    let roots: BTreeSet<_> = req.ids.iter().cloned().collect();
    let (prepared, unchanged) = prepare_selected(
        home,
        &selected,
        &installed,
        &roots,
        req.inactive,
        req.consent.publisher,
    )?;
    let approval_roots = poll_approval_roots(&roots, &prepared, &installed)?;
    let (document, hash) = transaction::plan_document(
        &prepared,
        &selected,
        &installed,
        &approval_roots,
        &policy.excluded,
    )?;
    let accepted = approve(&document, &hash, &prepared, &approval_roots, &req.consent)?;
    if serde_json::to_value(dependency_state::installed_quiet()?).map_err(|e| e.to_string())?
        != serde_json::to_value(&installed).map_err(|e| e.to_string())?
    {
        return Err(
            "installed app state changed after resolution; resolve and approve the new plan".into(),
        );
    }
    catalog_candidates::revalidate(home, req.source, &selected)?;
    policy.check_selected(&selected)?;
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
                req.consent.publisher,
            )?);
        }
    }
    Ok(results)
}

fn poll_approval_roots(
    roots: &BTreeSet<String>,
    prepared: &[transaction::Prepared],
    installed: &BTreeMap<String, host::ManagedReceipt>,
) -> Result<BTreeSet<String>, String> {
    let mut approval_roots = roots.clone();
    if std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() != Ok("1") {
        return Ok(approval_roots);
    }
    for p in prepared {
        let app = &p.row.entry.app_id;
        if approval_roots.contains(app) && breaks_prior_dependent(&p.row.entry, installed)? {
            approval_roots.remove(app);
        }
    }
    Ok(approval_roots)
}

fn breaks_prior_dependent(
    entry: &crate::app_registry_index::ListEntry,
    installed: &BTreeMap<String, host::ManagedReceipt>,
) -> Result<bool, String> {
    for (parent, receipt) in installed {
        if parent == &entry.app_id {
            continue;
        }
        let legacy = matches!(
            receipt.listing.dependencies,
            Some(app_identity_crypto::Dependencies::Legacy(_))
        );
        if let Some(range) = receipt
            .listing
            .dependency_requirements()?
            .get(&entry.app_id)
        {
            if !app_identity_crypto::dependency_satisfies(&entry.app_version, range, legacy)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

type PreparedSet = (Vec<transaction::Prepared>, Vec<host::ManagedReceipt>);

fn prepare_selected(
    home: &Path,
    selected: &[crate::app_registry_index::Resolution],
    installed: &BTreeMap<String, host::ManagedReceipt>,
    roots: &BTreeSet<String>,
    inactive: TargetInactive,
    publisher: Option<&str>,
) -> Result<PreparedSet, String> {
    let mut prepared = Vec::new();
    let mut unchanged = Vec::new();
    for row in selected {
        let prior = installed.get(&row.entry.app_id);
        let target_inactive = match inactive {
            TargetInactive::PreserveInstalled => prior.is_some_and(|p| p.inactive),
            TargetInactive::Uniform(flag) => {
                if roots.contains(&row.entry.app_id) {
                    flag
                } else if flag {
                    prior.is_none_or(|p| p.inactive)
                } else {
                    false
                }
            }
        };
        let expected_index = host::expected_receipt_index(row);
        let is_root = roots.contains(&row.entry.app_id);
        if let Some(prior) = prior.filter(|p| {
            p.sha == row.entry.sha
                && p.version == row.entry.app_version
                && p.channel == row.entry.channel
                && (!is_root || p.index == expected_index)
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
        let publisher = is_root.then_some(publisher).flatten();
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
    excluded: &[String],
) -> Result<(), String> {
    let consent = Consent {
        install: accept_install,
        publisher,
        dependency_plan,
        json,
        report: true,
        excluded,
    };
    let receipts = install(home, consent, inactive, ids, source)?;
    crate::origin_app::record_first_installed(home, ids, &receipts);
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
    let has_dependency_changes = prepared
        .iter()
        .any(|p| !roots.contains(&p.row.entry.app_id));
    let needs_dependency_plan = has_dependency_changes && consent.dependency_plan != Some(hash);
    if consent
        .dependency_plan
        .is_some_and(|accepted| accepted != hash)
    {
        return Err(plan_changed_error(
            consent.report,
            document,
            hash,
            has_dependency_changes,
        ));
    }
    if !needs_install && !needs_dependency_plan {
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
            if needs_dependency_plan {
                "Install or upgrade these dependencies and apply this plan?"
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
    let state = if needs_dependency_plan {
        "needs_dependency_approval"
    } else {
        "needs_install_consent"
    };
    let pending = json!({
        "state": state,
        "plan": document,
        "accept_dependency_plan": needs_dependency_plan.then_some(hash),
        "accept_install_required": needs_install,
    });
    let message = if needs_dependency_plan {
        format!(
            "review the plan and repeat with --accept-dependency-plan {hash}; --accept-install alone never approves installing or changing a dependency"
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

fn plan_changed_error(
    report: bool,
    document: &Value,
    hash: &str,
    has_dependency_changes: bool,
) -> String {
    let message = if has_dependency_changes {
        format!(
            "the accepted dependency plan does not match; nothing was changed; review the updated plan and repeat with --accept-dependency-plan {hash}"
        )
    } else {
        "the accepted dependency plan does not match; nothing was changed; all required dependencies are already installed, so repeat without --accept-dependency-plan"
            .into()
    };
    report_pending(
        report,
        &json!({
            "state": "dependency_plan_changed",
            "plan": document,
            "accept_dependency_plan": has_dependency_changes.then_some(hash),
        }),
        message,
    )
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
