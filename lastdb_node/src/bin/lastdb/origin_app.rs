//! Pre-connect Origin App tracking for a LastDB home (`<home>/origin-app.json`).
//!
//! Records the first top-level publicly listed third-party registry app installed on this home
//! strictly before the home connects to LastDB Cloud. Post-connect app installs are never recorded.

use crate::app_registry_index::managed::InstallReceipt;
use disk_format::dto_home::OriginAppFile;
use disk_format::layout::{
    CLOUD_CREDENTIALS_FILE, NATIVE_BACKUP_PENDING_FILE, NATIVE_BACKUP_REGISTRATION_FILE,
    ORIGIN_APP_FILE,
};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn origin_path(home: &Path) -> PathBuf {
    home.join(ORIGIN_APP_FILE)
}

fn path_present(path: &Path) -> bool {
    !matches!(
        path.symlink_metadata(),
        Err(e) if e.kind() == ErrorKind::NotFound
    )
}

/// True once `home` has saved or staged LastDB Cloud credentials.
#[must_use]
pub(crate) fn cloud_credentials_exist(home: &Path) -> bool {
    [
        CLOUD_CREDENTIALS_FILE,
        NATIVE_BACKUP_PENDING_FILE,
        NATIVE_BACKUP_REGISTRATION_FILE,
    ]
    .into_iter()
    .any(|name| path_present(&home.join(name)))
}

fn credentials_mtime_secs(home: &Path) -> Option<u64> {
    let dur = home
        .join(CLOUD_CREDENTIALS_FILE)
        .symlink_metadata()
        .ok()?
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?;
    Some(dur.as_secs())
}

/// True only when an installed receipt came from a pinned public registry listing (not an
/// unpinned `--trust-key`, private list locator, private list URL, or local directory index).
#[must_use]
pub(crate) fn is_public_registry_receipt(receipt: &InstallReceipt) -> bool {
    let audience_public = receipt
        .listing
        .audience
        .as_deref()
        .is_none_or(|v| v == "public");
    let index_public = receipt.is_pinned()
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
pub(crate) fn is_first_party_registry_receipt(receipt: &InstallReceipt) -> bool {
    app_identity_crypto::github_repo(&receipt.listing.source)
        .is_some_and(|(owner, _)| owner.eq_ignore_ascii_case("edgevector"))
}

/// True when an installed receipt came from a public registry listing whose signed source is a
/// valid third-party (non-`EdgeVector`) GitHub repository.
#[must_use]
pub(crate) fn is_eligible_origin_receipt(receipt: &InstallReceipt) -> bool {
    is_public_registry_receipt(receipt)
        && app_identity_crypto::github_repo(&receipt.listing.source)
            .is_some_and(|(owner, _)| !owner.eq_ignore_ascii_case("edgevector"))
}

/// Record the first eligible publicly listed top-level app installed on `home` only before Cloud
/// credentials exist and only if `<home>/origin-app.json` does not already exist.
pub(crate) fn record_first_installed(
    home: &Path,
    top_level_app_ids: &[String],
    receipts: &[InstallReceipt],
) {
    if cloud_credentials_exist(home) {
        return;
    }
    let path = origin_path(home);
    if path_present(&path) {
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

fn load_recorded_inner(home: &Path, require_pre_connect: bool) -> Option<String> {
    if require_pre_connect && cloud_credentials_exist(home) {
        return None;
    }
    let bytes = lastdb_node::profile::private_fs::read_file_limited(&origin_path(home), 4096, true)
        .ok()??;
    let parsed: OriginAppFile = serde_json::from_slice(&bytes).ok()?;
    if parsed.recorded_at > 0 {
        if let Some(creds_secs) = credentials_mtime_secs(home) {
            if parsed.recorded_at > creds_secs {
                return None;
            }
        }
    }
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

/// Read the pre-connect recorded Origin App for `home` during initial Cloud registration.
#[must_use]
pub(crate) fn load_pre_connect_recorded(home: &Path) -> Option<String> {
    load_recorded_inner(home, true)
}

/// Read the write-once recorded Origin App for `home`, ignoring post-connect app installs.
#[must_use]
pub(crate) fn load_recorded(home: &Path) -> Option<String> {
    load_recorded_inner(home, false)
}
