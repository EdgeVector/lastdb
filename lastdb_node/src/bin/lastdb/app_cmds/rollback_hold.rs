//! Releases held after a rollback, as an upgrade sees them.

use std::collections::BTreeMap;

use crate::app_registry_index::{
    managed::{self as host, InstallReceipt, ReceiptExt},
    ListEntry, Resolution,
};

/// True when this exact release was rolled back on this machine and is still held.
fn is_held(entry: &ListEntry) -> bool {
    host::app_root(&entry.app_id).is_ok_and(|root| host::is_rejected_source(&root, &entry.sha))
}

/// The releases a plan may choose from. An install names the release it wants, so it sees
/// them all. For an upgrade, a held release is left out while the installed release is still
/// listed, so the app stays where it is and the other apps still upgrade. Without a listed
/// installed release the held one stays in, and the plan reports the hold.
pub(super) fn candidates(
    rows: &[Resolution],
    installed: &BTreeMap<String, InstallReceipt>,
    upgrade: bool,
) -> Vec<Resolution> {
    if !upgrade {
        return rows.to_vec();
    }
    rows.iter()
        .filter(|row| {
            let Some(prior) = installed.get(&row.entry.app_id) else {
                return true;
            };
            let prior_entry = prior.entry();
            row.entry.sha == prior.sha
                || !is_held(&row.entry)
                || !rows.iter().any(|other| other.entry == prior_entry)
        })
        .cloned()
        .collect()
}

/// Why a newer listed release is not installed, when that is a rollback hold.
pub(super) fn reason(entry: &ListEntry) -> Option<String> {
    is_held(entry).then(|| {
        format!(
            "held after a rollback; wait for a newer release, or retry it with `lastdb app install {} --accept-install`",
            entry.app_id
        )
    })
}
