//! Write-once Origin App tracking for a LastDB home (`<home>/origin-app.json`).
//!
//! Records the first top-level publicly listed third-party registry app installed on this home so
//! `lastdb cloud payment checkout` can attribute the $1/month Origin App share
//! automatically unless overridden with `--origin-app` or `--no-origin-app`.

use crate::app_registry_index::managed::ManagedReceipt;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const ORIGIN_APP_FILE: &str = "origin-app.json";

/// Reserved first-party apps excluded from claiming third-party Origin App slots.
const RESERVED_FIRST_PARTY_APPS: &[&str] = &[
    "brain",
    "dogfood-graph",
    "kanban",
    "lastdb-browser",
    "lastsecrets",
    "org",
    "routines",
    "search",
    "situations",
];

#[derive(Debug, Serialize, Deserialize)]
struct RecordedOriginApp {
    app_id: String,
    recorded_at: u64,
}

fn origin_path(home: &Path) -> PathBuf {
    home.join(ORIGIN_APP_FILE)
}

#[must_use]
pub(crate) fn is_reserved_first_party(app_id: &str) -> bool {
    RESERVED_FIRST_PARTY_APPS.contains(&app_id)
}

#[must_use]
pub(crate) fn is_eligible_app_id(app_id: &str) -> bool {
    crate::app_registry_index::valid_app_id(app_id) && !is_reserved_first_party(app_id)
}

/// True only when an installed receipt came from a public registry listing (not a private list
/// locator, private list URL, or local directory index).
#[must_use]
pub(crate) fn is_public_registry_receipt(receipt: &ManagedReceipt) -> bool {
    let audience_public = receipt
        .listing
        .audience
        .as_deref()
        .is_none_or(|v| v == "public");
    let index_public = receipt.index.starts_with("https://")
        && !receipt.index.contains("/private/")
        && lastdb_node::profile::endpoints::private_list_prefix_for(&receipt.index).is_none();
    audience_public && index_public
}

/// Record the first eligible publicly listed top-level app installed on `home` if
/// `<home>/origin-app.json` does not already exist. Best-effort: never fails an app install.
pub(crate) fn record_first_installed(
    home: &Path,
    top_level_app_ids: &[String],
    receipts: &[ManagedReceipt],
) {
    let path = origin_path(home);
    if path.exists() {
        return;
    }
    let Some(app_id) = top_level_app_ids
        .iter()
        .map(|raw| raw.trim().to_ascii_lowercase())
        .find(|id| {
            is_eligible_app_id(id)
                && receipts
                    .iter()
                    .find(|r| r.app_id == *id)
                    .is_some_and(is_public_registry_receipt)
        })
    else {
        return;
    };
    let recorded_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let payload = RecordedOriginApp {
        app_id,
        recorded_at,
    };
    let Ok(bytes) = serde_json::to_vec_pretty(&payload) else {
        return;
    };
    let _ = crate::write_new_private_file(&path, &bytes, "origin app attribution");
}

/// Read the write-once recorded Origin App for `home`, if present, eligible, and still backed by a
/// publicly listed installed app receipt (when installed).
#[must_use]
pub(crate) fn load_recorded(home: &Path) -> Option<String> {
    let bytes = std::fs::read(origin_path(home)).ok()?;
    let parsed: RecordedOriginApp = serde_json::from_slice(&bytes).ok()?;
    let id = parsed.app_id.trim().to_ascii_lowercase();
    if !is_eligible_app_id(&id) {
        return None;
    }
    if let Ok(root) = crate::app_registry_index::managed::app_root(&id) {
        if let Ok(receipt) = crate::app_registry_index::managed::receipt(&root.join("current")) {
            if !is_public_registry_receipt(&receipt) {
                return None;
            }
        }
    }
    Some(id)
}
