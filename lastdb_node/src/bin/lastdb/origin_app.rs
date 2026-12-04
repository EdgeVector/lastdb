//! Write-once Origin App tracking for a LastDB home (`<home>/origin-app.json`).
//!
//! Records the first top-level third-party registry app installed on this home so
//! `lastdb cloud payment checkout` can attribute the $1/month Origin App share
//! automatically unless overridden with `--origin-app` or `--no-origin-app`.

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

/// Record the first eligible top-level app installed on `home` if `<home>/origin-app.json`
/// does not already exist. Best-effort: never fails an app install.
pub(crate) fn record_first_installed(home: &Path, top_level_app_ids: &[String]) {
    let path = origin_path(home);
    if path.exists() {
        return;
    }
    let Some(app_id) = top_level_app_ids
        .iter()
        .map(|raw| raw.trim().to_ascii_lowercase())
        .find(|id| is_eligible_app_id(id))
    else {
        return;
    };
    let recorded_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, std::time::Duration::as_secs);
    let payload = RecordedOriginApp {
        app_id,
        recorded_at,
    };
    let Ok(bytes) = serde_json::to_vec_pretty(&payload) else {
        return;
    };
    let _ = crate::write_new_private_file(&path, &bytes, "origin app attribution");
}

/// Read the write-once recorded Origin App for `home`, if present and eligible.
#[must_use]
pub(crate) fn load_recorded(home: &Path) -> Option<String> {
    let bytes = std::fs::read(origin_path(home)).ok()?;
    let parsed: RecordedOriginApp = serde_json::from_slice(&bytes).ok()?;
    let id = parsed.app_id.trim().to_ascii_lowercase();
    is_eligible_app_id(&id).then_some(id)
}
