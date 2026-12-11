//! Candidate deduplication, symmetric immutability validation, and post-approval revalidation.

use std::path::Path;

use app_identity_crypto::DependencyDeclaration;
use lastdb_node::profile::endpoints::Environment;

use super::{load_catalog, Catalog, CatalogSource, Scope};
use crate::app_registry_index::{self as registry, managed::ManagedReceipt, Resolution};

#[path = "catalog_compat.rs"]
mod compat;

pub(super) use compat::{explain, CompatibilityTracker};

/// Recheck only the exact selected catalogue sources just before activation.
pub fn revalidate(
    home: &Path,
    source: &CatalogSource,
    selected: &[Resolution],
) -> Result<(), String> {
    let installed = registry::dependency_state::installed_quiet()?;
    let mut scope = Scope::new(home, source)?;
    scope.fresh = true;
    for row in selected {
        if is_unchanged_local_checkout(row, &installed) {
            continue;
        }
        let index = row.raw_base.clone().unwrap_or_else(|| {
            registry::strip_interface_suffix(&row.index, &row.entry.channel, row.entry.api_version)
                .unwrap_or(&row.index)
                .to_owned()
        });
        if scope
            .include(Some(&index), &row.entry.channel, false)?
            .is_some()
        {
            return Err(format!(
                "selected catalogue for '{}' could not be read or verified; nothing was changed",
                row.entry.app_id
            ));
        }
    }
    if selected.iter().any(|row| {
        !is_unchanged_local_checkout(row, &installed)
            && !scope
                .rows
                .iter()
                .any(|fresh| fresh.entry == row.entry && same_source(fresh, row))
    }) {
        return Err("registry release eligibility changed after approval; resolve and approve the new plan; nothing was changed".into());
    }
    Ok(())
}

fn is_unchanged_local_checkout(
    row: &Resolution,
    installed: &std::collections::BTreeMap<String, ManagedReceipt>,
) -> bool {
    row.trust == "local-checkout"
        && installed.get(&row.entry.app_id).is_some_and(|prior| {
            prior.trust == "local-checkout"
                && prior.sha == row.entry.sha
                && prior.version == row.entry.app_version
                && prior.index == row.index
                && prior.listing == row.entry
        })
}

fn same_source(left: &Resolution, right: &Resolution) -> bool {
    left.trust == right.trust
        && match (&left.raw_base, &right.raw_base) {
            (Some(left), Some(right)) => left == right,
            (None, None) => left.index == right.index,
            _ => false,
        }
}

pub(super) fn ingest_catalog(scope: &mut Scope<'_>, catalog: Catalog) -> Result<(), String> {
    for rev in &catalog.list.revocations {
        if !scope.revocations.contains(rev) {
            scope.revocations.push(rev.clone());
        }
    }
    for rot in &catalog.list.key_rotations {
        if !scope.key_rotations.contains(rot) {
            scope.key_rotations.push(rot.clone());
        }
    }
    append_candidates(
        &mut scope.rows,
        &mut scope.compat,
        catalog,
        scope.outbox,
        (&scope.revocations, &scope.key_rotations),
    )?;
    let (revs, rots) = (&scope.revocations, &scope.key_rotations);
    scope.rows.retain(|row| {
        !registry::is_entry_revoked_with_rotations(&row.entry, revs, rots)
            && row.tarball.as_ref().is_none_or(|meta| {
                !registry::is_tarball_revoked_with_rotations(&row.entry.app_id, meta, revs, rots)
            })
    });
    for row in &mut scope.rows {
        for rev in &scope.revocations {
            if rev.statement.app_id == row.entry.app_id && !row.revocations.contains(rev) {
                row.revocations.push(rev.clone());
            }
        }
        for rot in &scope.key_rotations {
            if rot.app_id == row.entry.app_id && !row.key_rotations.contains(rot) {
                row.key_rotations.push(rot.clone());
            }
        }
    }
    Ok(())
}

pub(super) fn append_candidates(
    rows: &mut Vec<Resolution>,
    compat: &mut CompatibilityTracker,
    catalog: Catalog,
    outbox: u32,
    (scope_revocations, scope_rotations): (
        &[registry::SignedAppRevocation],
        &[registry::SignedAppKeyRotation],
    ),
) -> Result<(), String> {
    compat.record(&catalog);
    let Catalog {
        list,
        location,
        trust,
        ..
    } = catalog;
    let raw_base = location.raw_url_base().map(str::to_owned);
    let list_revocations = list.revocations;
    let list_rotations = list.key_rotations;
    let tarballs = list.tarballs;
    for entry in list.apps.into_iter().chain(list.releases) {
        if registry::is_entry_revoked_with_rotations(&entry, &list_revocations, &list_rotations)
            || registry::is_entry_revoked_with_rotations(&entry, scope_revocations, scope_rotations)
            || entry.outbox_format_version.is_some_and(|v| v != outbox)
        {
            continue;
        }
        if conflicts_with_existing_release(rows, &entry) {
            return Err(format!(
                "registry disagrees on immutable release {} {}",
                entry.app_id, entry.app_version
            ));
        }
        let index = location.describe_interface(&entry.channel, entry.api_version);
        let tarball = tarballs
            .get(&app_identity_crypto::tarball_key(&entry.app_id, &entry.sha))
            .cloned();
        if let Some(meta) = &tarball {
            if meta.publisher_key != entry.publisher_key {
                return Err(format!(
                    "tarball publisher key does not match release entry for {}",
                    entry.app_id
                ));
            }
            if registry::is_tarball_revoked_with_rotations(
                &entry.app_id,
                meta,
                &list_revocations,
                &list_rotations,
            ) || registry::is_tarball_revoked_with_rotations(
                &entry.app_id,
                meta,
                scope_revocations,
                scope_rotations,
            ) {
                continue;
            }
        }
        if rows.iter().any(|row| {
            row.entry == entry
                && row.index == index
                && row.raw_base == raw_base
                && row.trust == trust
        }) {
            continue;
        }
        let (key_rotations, revocations) = collect_entry_trust_links(
            &entry.app_id,
            &list_rotations,
            &list_revocations,
            scope_revocations,
        );
        rows.push(Resolution {
            index,
            raw_base: raw_base.clone(),
            entry,
            trust: trust.clone(),
            tarball,
            key_rotations,
            revocations,
        });
    }
    Ok(())
}

fn conflicts_with_existing_release(rows: &[Resolution], entry: &registry::ListEntry) -> bool {
    let versioned = entry
        .dependencies
        .as_ref()
        .is_some_and(app_identity_crypto::Dependencies::is_versioned);
    rows.iter().any(|old| {
        if old.entry.app_id != entry.app_id || old.entry.app_version != entry.app_version {
            return false;
        }
        let either_versioned = versioned
            || old
                .entry
                .dependencies
                .as_ref()
                .is_some_and(app_identity_crypto::Dependencies::is_versioned);
        either_versioned
            && (old.entry.source != entry.source
                || old.entry.sha != entry.sha
                || old.entry.publisher_key != entry.publisher_key)
    })
}

fn collect_entry_trust_links(
    app_id: &str,
    list_rotations: &[registry::SignedAppKeyRotation],
    list_revocations: &[registry::SignedAppRevocation],
    scope_revocations: &[registry::SignedAppRevocation],
) -> (
    Vec<registry::SignedAppKeyRotation>,
    Vec<registry::SignedAppRevocation>,
) {
    let key_rotations = list_rotations
        .iter()
        .filter(|rot| rot.app_id == app_id)
        .cloned()
        .collect();
    let mut revocations = Vec::new();
    for rev in list_revocations.iter().chain(scope_revocations.iter()) {
        if rev.statement.app_id == app_id && !revocations.contains(rev) {
            revocations.push(rev.clone());
        }
    }
    (key_rotations, revocations)
}

/// An explicit index permits retaining an installed dependency, not discovering
/// replacements at its source. Admit only the freshly eligible exact declaration.
pub(super) fn retain_installed(
    scope: &mut Scope<'_>,
    receipt: &ManagedReceipt,
) -> Result<Option<&'static str>, String> {
    if receipt.app_id != receipt.listing.app_id
        || receipt.sha != receipt.listing.sha
        || receipt.version != receipt.listing.app_version
        || receipt.channel != receipt.listing.channel
        || receipt.publisher != receipt.listing.publisher_key
    {
        return Err("the installed dependency receipt has inconsistent release identity".into());
    }
    let Ok(location) = registry::IndexLocation::resolve(Some(&receipt.index), scope.env) else {
        return Ok(Some(
            "the installed dependency source configuration is unsupported",
        ));
    };
    let target = scope.env.unwrap_or_else(Environment::from_env_or_prod);
    if location
        .raw_url_base()
        .and_then(lastdb_node::profile::endpoints::environment_for_registry_index_url)
        .is_some_and(|env| env != target)
    {
        return Ok(Some(
            "the installed dependency source belongs to another environment",
        ));
    }
    let Ok(mut catalog) = load_catalog(
        scope.home,
        Some(&receipt.channel),
        Some(&receipt.index),
        scope.env,
        None,
        true,
    ) else {
        return Ok(Some(
            "the installed dependency source could not be freshly read or verified",
        ));
    };
    if catalog.trust != receipt.trust || !catalog.trust.starts_with("pinned:") {
        return Ok(Some(
            "the installed dependency source no longer has the recorded pinned trust",
        ));
    }
    for rev in &catalog.list.revocations {
        if !scope.revocations.contains(rev) {
            scope.revocations.push(rev.clone());
        }
    }
    for rot in &catalog.list.key_rotations {
        if !scope.key_rotations.contains(rot) {
            scope.key_rotations.push(rot.clone());
        }
    }
    if registry::is_entry_revoked_with_rotations(
        &receipt.listing,
        &scope.revocations,
        &scope.key_rotations,
    ) {
        return Ok(Some("the installed dependency matches a signed revocation"));
    }
    catalog.list.apps.retain(|entry| entry == &receipt.listing);
    catalog
        .list
        .releases
        .retain(|entry| entry == &receipt.listing);
    catalog
        .incompatible
        .retain(|inc| inc.app_id == receipt.app_id);
    if catalog.list.apps.is_empty() && catalog.list.releases.is_empty() {
        if catalog.has_incompatible_app(&receipt.app_id) {
            scope
                .compat
                .record_incompatible_app(&receipt.app_id, &receipt.channel);
        }
        return Ok(Some(
            "the exact installed dependency is no longer eligible at its recorded source",
        ));
    }
    let revocations = scope.revocations.clone();
    let rotations = scope.key_rotations.clone();
    append_candidates(
        &mut scope.rows,
        &mut scope.compat,
        catalog,
        scope.outbox,
        (&revocations, &rotations),
    )?;
    Ok(None)
}

pub(super) fn is_private_receipt(
    receipt: &crate::app_registry_index::managed::ManagedReceipt,
) -> bool {
    let idx = receipt.index.trim();
    idx.starts_with("lastsecrets://")
        || idx == "private"
        || idx.starts_with("private:")
        || lastdb_node::profile::endpoints::private_list_prefix_for(idx).is_some()
        || receipt.listing.audience.as_deref() == Some("private")
}
