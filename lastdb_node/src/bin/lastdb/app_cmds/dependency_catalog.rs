//! Candidate deduplication, symmetric immutability validation, and post-approval revalidation.

use std::path::Path;

use app_identity_crypto::DependencyDeclaration;

use super::{Catalog, CatalogSource, Scope};
use crate::app_registry_index::Resolution;

/// Recheck only the exact selected catalogue sources after plan approval.
pub fn revalidate(
    home: &Path,
    source: &CatalogSource,
    selected: &[Resolution],
) -> Result<(), String> {
    let mut scope = Scope::new(home, source)?;
    scope.fresh = true;
    for row in selected {
        let suffix = format!("/{}/api/{}.json", row.entry.channel, row.entry.api_version);
        let index = row
            .raw_base
            .clone()
            .unwrap_or_else(|| row.index.trim_end_matches(&suffix).to_owned());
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
        !scope
            .rows
            .iter()
            .any(|fresh| fresh.entry == row.entry && same_source(fresh, row))
    }) {
        return Err("registry release eligibility changed after approval; resolve and approve the new plan; nothing was changed".into());
    }
    Ok(())
}

fn same_source(left: &Resolution, right: &Resolution) -> bool {
    left.trust == right.trust
        && match (&left.raw_base, &right.raw_base) {
            (Some(left), Some(right)) => left == right,
            (None, None) => left.index == right.index,
            _ => false,
        }
}

pub(super) fn append_candidates(
    rows: &mut Vec<Resolution>,
    catalog: Catalog,
    outbox: u32,
) -> Result<(), String> {
    let Catalog {
        list,
        location,
        trust,
        ..
    } = catalog;
    let raw_base = location.raw_url_base().map(str::to_owned);
    for entry in list.apps.into_iter().chain(list.releases) {
        if entry
            .outbox_format_version
            .is_some_and(|version| version != outbox)
        {
            continue;
        }
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(app_identity_crypto::Dependencies::is_versioned);
        let conflicts = rows.iter().any(|old| {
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
        });
        if conflicts {
            return Err(format!(
                "registry disagrees on immutable release {} {}",
                entry.app_id, entry.app_version
            ));
        }
        let index = location.describe_interface(&entry.channel, entry.api_version);
        if rows.iter().any(|row| {
            row.entry == entry
                && row.index == index
                && row.raw_base == raw_base
                && row.trust == trust
        }) {
            continue;
        }
        rows.push(Resolution {
            index,
            raw_base: raw_base.clone(),
            entry,
            trust: trust.clone(),
        });
    }
    Ok(())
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
