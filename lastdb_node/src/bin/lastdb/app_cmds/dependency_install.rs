//! One dependency-aware path for requested installs and registry upgrades.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use app_identity_crypto::DependencyRequirements;

use super::{
    catalog_candidates, dependency_consent, install_policy::InstallPolicy, print_pretty_json,
    CatalogSource,
};
use crate::app_registry_index::{
    self as registry, dependency_state, dependency_transaction as transaction, managed as host,
    managed::ReceiptExt,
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
) -> Result<Vec<host::ManagedAppReceiptFile>, String> {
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
        None,
    )
}

pub(super) fn upgrade(
    home: &Path,
    consent: Consent<'_>,
    ids: &[String],
    source: &CatalogSource,
    root_channels: &BTreeMap<String, String>,
    root_indexes: &BTreeMap<String, String>,
    trust_out: &mut super::revocation_enforce::TrustLinks,
) -> Result<Vec<host::ManagedAppReceiptFile>, String> {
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
        Some(trust_out),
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

fn run_plan(
    home: &Path,
    req: &PlanRequest<'_>,
    trust_out: Option<&mut super::revocation_enforce::TrustLinks>,
) -> Result<Vec<host::ManagedAppReceiptFile>, String> {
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
    let mut trust = (Vec::new(), Vec::new());
    let resolve_result = catalog_candidates::resolve(home, &resolve_req, &installed, &mut trust);
    if let Some(out) = trust_out {
        *out = trust.clone();
    }
    let selected = resolve_result?;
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
    if !req.consent.json && std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() != Ok("1") {
        print_access_preview(&prepared);
    }
    let approval_roots = poll_approval_roots(&roots, &prepared, &installed)?;
    let (document, hash) = transaction::plan_document(
        &prepared,
        &selected,
        &installed,
        &approval_roots,
        &policy.excluded,
    )?;
    let accepted =
        dependency_consent::approve(&document, &hash, &prepared, &approval_roots, &req.consent)?;
    if !host::same_installed_state(&dependency_state::installed_quiet()?, &installed) {
        return Err(
            "installed app state changed after resolution; resolve and approve the new plan".into(),
        );
    }
    catalog_candidates::revalidate(home, req.source, &selected)?;
    policy.check_selected(&selected)?;
    let mut results = transaction::activate_all(&prepared, home, accepted)?;
    for p in &prepared {
        if let Some(prior) = &p.prior {
            if prior.sha != p.row.entry.sha
                && registry::is_entry_revoked_with_rotations(&prior.entry(), &trust.0, &trust.1)
            {
                host::record_rejected_source(&prior.app_id, &prior.sha)?;
            }
        }
    }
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

/// Say in plain words what each app can reach (a new install) or what its
/// access change is (an upgrade). This prints; it never decides consent.
fn print_access_preview(prepared: &[transaction::Prepared]) {
    if cfg!(target_os = "macos") && !prepared.is_empty() {
        eprintln!(
            "Host access: the default macOS app sandbox protects LastDB's files and owner socket. App code can use the network and ordinary workspace files."
        );
    }
    for p in prepared {
        let prior = p.prior.as_ref().and_then(|r| r.entry().access);
        let lines = registry::access_preview_lines(prior.as_ref(), p.row.entry.access.as_ref());
        let mut lines = lines.iter();
        if let Some(first) = lines.next() {
            eprintln!(
                "{} {}: {first}",
                p.row.entry.app_id, p.row.entry.app_version
            );
            for line in lines {
                eprintln!("  {line}");
            }
        }
    }
}

fn poll_approval_roots(
    roots: &BTreeSet<String>,
    prepared: &[transaction::Prepared],
    installed: &BTreeMap<String, host::ManagedAppReceiptFile>,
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
    installed: &BTreeMap<String, host::ManagedAppReceiptFile>,
) -> Result<bool, String> {
    for (parent, receipt) in installed {
        if parent == &entry.app_id {
            continue;
        }
        if let Some(range) = receipt
            .entry()
            .dependency_requirements()?
            .get(&entry.app_id)
        {
            if !app_identity_crypto::npm_satisfies(&entry.app_version, range)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

type PreparedSet = (Vec<transaction::Prepared>, Vec<host::ManagedAppReceiptFile>);

fn prepare_selected(
    home: &Path,
    selected: &[crate::app_registry_index::Resolution],
    installed: &BTreeMap<String, host::ManagedAppReceiptFile>,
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
                && p.entry().access == row.entry.access
                && p.entry().dependency_requirements().ok()
                    == row.entry.dependency_requirements().ok()
        }) {
            transaction::check_manifest(
                &host::app_root(&prior.app_id)?.join("current/source"),
                &row.entry,
            )?;
            // Root apps in `unchanged` are reconciled once via `host::install` in
            // `run_plan` (after restoring any lost grant), avoiding duplicate probe runs.
            if !is_root {
                host::verify(
                    &host::app_root(&prior.app_id)?,
                    (!prior.inactive).then_some(home),
                    prior,
                )?;
            }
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
    print_pretty_json(
        &receipts
            .iter()
            .map(ReceiptExt::redacted)
            .collect::<Vec<_>>(),
    );
    host::install_poll(home)
}

pub(super) fn pending_error(error: &str) -> Option<dependency_consent::PendingApproval> {
    dependency_consent::pending_error(error)
}
