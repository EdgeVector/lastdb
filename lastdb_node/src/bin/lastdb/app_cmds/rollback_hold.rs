//! Releases held after a rollback, as an upgrade sees them.

use std::collections::BTreeMap;

use crate::app_registry_index::{
    managed::{self as host, InstallReceipt},
    ListEntry, Resolution,
};

/// True when this exact release was rolled back on this machine and is still held.
fn is_held(entry: &ListEntry) -> bool {
    host::app_root(&entry.app_id).is_ok_and(|root| host::is_rejected_source(&root, &entry.sha))
}

/// True when this listing is the installed release. A receipt does not keep every member of
/// a listing (the description, for one), so the two are matched by identity.
fn is_installed(entry: &ListEntry, prior: &InstallReceipt) -> bool {
    entry.app_id == prior.app_id
        && entry.sha == prior.sha
        && entry.app_version == prior.app_version
        && entry.channel == prior.channel.name()
        && entry.publisher_key == prior.publisher
}

/// The command that retries a held release. It names the channel, because an install without
/// one moves the app to the default channel.
pub(in super::super) fn retry_command(entry: &ListEntry) -> String {
    format!(
        "lastdb app install {} --channel {} --accept-install",
        entry.app_id, entry.channel
    )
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
            row.entry.sha == prior.sha
                || !is_held(&row.entry)
                || !rows.iter().any(|other| is_installed(&other.entry, prior))
        })
        .cloned()
        .collect()
}

/// Why a newer listed release is not installed, when that is a rollback hold.
pub(super) fn reason(entry: &ListEntry) -> Option<String> {
    is_held(entry).then(|| {
        format!(
            "held after a rollback; wait for a newer release, or retry it with `{}`",
            retry_command(entry)
        )
    })
}
