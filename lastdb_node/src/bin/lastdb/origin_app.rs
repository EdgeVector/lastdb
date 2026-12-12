//! Write-once Origin App tracking for a LastDB home (`<home>/origin-app.json`).
//!
//! Records the first top-level publicly listed third-party registry app installed on this home so
//! `lastdb cloud payment checkout` can attribute the $1/month Origin App share
//! automatically unless overridden with `--origin-app` or `--no-origin-app`.

use crate::app_registry_index::managed::ManagedAppReceiptFile;
use disk_format::dto_home::OriginAppFile;
use disk_format::layout::ORIGIN_APP_FILE;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn origin_path(home: &Path) -> PathBuf {
    home.join(ORIGIN_APP_FILE)
}

/// True only when an installed receipt came from a pinned public registry listing (not an
/// unpinned `--trust-key`, private list locator, private list URL, or local directory index).
#[must_use]
pub(crate) fn is_public_registry_receipt(receipt: &ManagedAppReceiptFile) -> bool {
    let audience_public = receipt
        .listing
        .audience
        .as_deref()
        .is_none_or(|v| v == "public");
    let index_public = receipt.trust.starts_with("pinned:")
        && receipt.index.starts_with("https://")
        && !receipt.index.contains("/private/")
        && lastdb_node::profile::endpoints::environment_for_registry_index_url(&receipt.index)
            .is_some()
        && lastdb_node::profile::endpoints::private_list_prefix_for(&receipt.index).is_none();
    audience_public && index_public
}

/// True when an installed receipt's signed repository source belongs to the first-party
/// `EdgeVector` GitHub organization.
#[must_use]
pub(crate) fn is_first_party_registry_receipt(receipt: &ManagedAppReceiptFile) -> bool {
    app_identity_crypto::github_repo(&receipt.listing.source)
        .is_some_and(|(owner, _)| owner.eq_ignore_ascii_case("edgevector"))
}

/// True when an installed receipt came from a public registry listing whose signed source is a
/// valid third-party (non-`EdgeVector`) GitHub repository.
#[must_use]
pub(crate) fn is_eligible_origin_receipt(receipt: &ManagedAppReceiptFile) -> bool {
    is_public_registry_receipt(receipt)
        && app_identity_crypto::github_repo(&receipt.listing.source)
            .is_some_and(|(owner, _)| !owner.eq_ignore_ascii_case("edgevector"))
}

/// Record the first eligible publicly listed top-level app installed on `home` if
/// `<home>/origin-app.json` does not already exist. Best-effort: never fails an app install.
pub(crate) fn record_first_installed(
    home: &Path,
    top_level_app_ids: &[String],
    receipts: &[ManagedAppReceiptFile],
) {
    let path = origin_path(home);
    if path.exists() {
        return;
    }
    let Some(app_id) = top_level_app_ids
        .iter()
        .map(|raw| raw.trim().to_ascii_lowercase())
        .find(|id| {
            crate::app_registry_index::valid_app_id(id)
                && receipts
                    .iter()
                    .find(|r| r.app_id == *id)
                    .is_some_and(is_eligible_origin_receipt)
        })
    else {
        return;
    };
    let recorded_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let payload = OriginAppFile {
        app_id,
        recorded_at,
    };
    let Ok(bytes) = serde_json::to_vec_pretty(&payload) else {
        return;
    };
    let _ = crate::write_new_private_file(&path, &bytes, "origin app attribution");
}

/// Read the write-once recorded Origin App for `home`, if present, valid, and still backed by an
/// eligible publicly listed third-party app receipt (when installed).
#[must_use]
pub(crate) fn load_recorded(home: &Path) -> Option<String> {
    let bytes = lastdb_node::profile::private_fs::read_file_limited(&origin_path(home), 4096, true)
        .ok()??;
    let parsed: OriginAppFile = serde_json::from_slice(&bytes).ok()?;
    let id = parsed.app_id.trim().to_ascii_lowercase();
    if !crate::app_registry_index::valid_app_id(&id) {
        return None;
    }
    if let Ok(root) = crate::app_registry_index::managed::app_root(&id) {
        if let Ok(receipt) = crate::app_registry_index::managed::receipt(&root.join("current")) {
            if !is_eligible_origin_receipt(&receipt) {
                return None;
            }
        }
    }
    Some(id)
}
