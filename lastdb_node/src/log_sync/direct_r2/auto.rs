//! Automatic Direct Sync selection for a fresh home, before its first database opens.
use std::path::Path;
use std::time::Instant;

use futures::{FutureExt, StreamExt};

use crate::host::{Host, R2_MODE};

pub(super) fn absent(path: &Path) -> bool {
    matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// A home initialized by the CLI may hold an identity and cloud credentials,
/// but no database or previous boot state.
pub(super) fn fresh(home: &Path) -> bool {
    let entries = match std::fs::read_dir(home) {
        Ok(entries) => entries,
        Err(error) => return error.kind() == std::io::ErrorKind::NotFound,
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return false;
        };
        if matches!(
            name,
            "databases"
                | "data"
                | ".shutdown_flush_ready"
                | "last_boot_error.txt"
                | "sessions.jsonl"
        ) || name.starts_with("direct-r2")
        {
            return false;
        }
        if name == disk_format::layout::LOG_SYNC_DIR && !fresh_log_sync(&entry.path()) {
            return false;
        }
    }
    true
}

fn fresh_log_sync(path: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(path) else {
        return false;
    };
    entries.into_iter().all(|entry| {
        entry.is_ok_and(|entry| {
            let name = entry.file_name();
            name == disk_format::layout::LOG_SYNC_WAKE_FILE
                || name == disk_format::layout::LOG_SYNC_DISABLED_FILE
        })
    })
}

/// Whether this build and environment automatically select Direct Sync for this home.
///
/// Fresh homes with no credentials, and fresh homes with a verified enrolled
/// `CloudConnection` for this environment, may auto-mark. A credentials-only
/// recovery home (`connection: None`, Cloud Sync off) stays on the classic
/// relay: marking it would fail the same connection check that startup
/// validation runs after writing `direct-r2-home.json`.
#[must_use]
pub fn eligible(home: &Path) -> bool {
    // The selected environment offers Direct Sync by having a read origin. A plain-HTTP API
    // is a local relay.
    let Ok(environment) = super::require_environment() else {
        return false;
    };
    let api = crate::profile::endpoints::cloud_api_url_for(environment);
    if !(api.is_empty() || api.starts_with("https://"))
        || !absent(&home.join(R2_MODE))
        || !fresh(home)
    {
        return false;
    }
    match crate::cloud::load_verified_cloud_credentials(home) {
        Ok(None) => true,
        Ok(Some(creds)) => {
            // Same enrollment gate as `startup::connection`: API URL alone is not enough.
            creds.env == environment
                && creds.connection.is_some()
                && creds.expected_account_id.is_some()
                && creds.api_url.starts_with("https://")
        }
        Err(_) => false,
    }
}

/// Mark an eligible fresh home while the caller holds its exclusive lock.
/// Existing unmarked homes remain on the classic relay.
///
/// # Errors
/// Returns an invalid read origin or a failure to create the identity or marker.
pub fn enable(home: &Path, seed: Option<&[u8; 32]>) -> Result<bool, String> {
    super::startup::prepare_environment(home, false);
    if !eligible(home) {
        return Ok(false);
    }
    super::read_origin()?;
    let seed = crate::host::identity_file::prepare_direct(home, seed)?;
    super::startup::mark_seed(home, &seed)?;
    Ok(true)
}

/// True while a Direct Sync home has no cloud credentials at all. An owner on a local relay
/// needs none.
pub(crate) fn unenrolled(home: &Path) -> bool {
    crate::cloud::local_owner_relay().is_none()
        && absent(&home.join(crate::cloud::CLOUD_CREDENTIALS_FILE))
}

/// Select the DEV environment of a signed DEV-only build for a marked home.
pub fn prepare_marked_environment(home: &Path) {
    super::startup::prepare_environment(home, false);
}

/// Validate a marked home without requiring cloud enrollment.
///
/// # Errors
/// Refuses an environment without Direct Sync, another environment, or a different owner's marker.
pub fn validate(home: &Path, seed: Option<&[u8; 32]>) -> Result<(), String> {
    super::require_environment()?;
    let stored = crate::offline_home::read_home_identity_seed(home)?;
    let stored = stored
        .as_deref()
        .or(seed)
        .ok_or("Direct Sync needs a home identity")?;
    if seed.is_some_and(|seed| seed != stored) {
        return Err("the supplied seed does not match identity.key".into());
    }
    let database = crate::personal_identity::database_id(stored);
    let raw = crate::offline_home::read_private_named(
        &home.join(R2_MODE),
        128,
        "invalid R2 selection",
        "invalid R2 selection",
    )?
    .ok_or("direct R2 selection missing")?;
    if serde_json::from_slice::<String>(&raw).ok().as_deref() != Some(database.as_str()) {
        return Err("direct R2 enrollment differs from this owner".into());
    }
    if !unenrolled(home) {
        super::startup::validate_connection(home, stored)?;
    }
    Ok(())
}

/// Select DEV for an embedded node whose normal relay URL is the DEV cloud API.
#[cfg(feature = "embedded")]
pub(crate) fn prepare_embedded_environment(home: &Path) {
    super::startup::prepare_environment(home, true);
}

/// How the turn of a received database ended, or why it failed.
pub(crate) type PublicEnd = Result<PublicStep, String>;

#[derive(Clone, Copy, Default)]
pub(crate) struct PublicStep {
    /// It read something.
    pub(crate) moved: bool,
    /// It stopped at its time limit while it still found files.
    pub(crate) more: bool,
}

/// Sync the received databases and retry waiting joins without an account. Each gets one turn,
/// and one that finds more goes on until `until`.
pub(crate) async fn public_turn(host: &Host, until: Instant) -> Vec<(String, PublicEnd)> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Vec::new();
    }
    let shares: Vec<String> = host
        .owned
        .rows()
        .iter()
        .filter(|row| super::share::is_given_direct_r2(host, &row.id))
        .map(|row| row.id.clone())
        .collect();
    futures::stream::iter(shares)
        .map(|id| async move {
            // Without its type: the daemon's task around it is at the compiler's depth limit.
            let ended = public_steps(host, &id, until).boxed().await;
            (id, ended)
        })
        .buffer_unordered(super::TURNS_AT_ONCE)
        .collect()
        .await
}

async fn public_steps(host: &Host, id: &str, until: Instant) -> PublicEnd {
    let mut moved = false;
    loop {
        let step = public_step(host, id).await?;
        moved |= step.moved;
        if !step.more || Instant::now() >= until {
            return Ok(PublicStep { moved, ..step });
        }
    }
}

async fn public_step(host: &Host, id: &str) -> PublicEnd {
    if host.databases.waiting_entry(id).is_some() {
        let _ = crate::log_sync::open_waiting(host, id).await;
        if let Some(waiting) = host.databases.waiting().iter().find(|w| w.id == id) {
            super::metrics::trace::failure("public", &waiting.error);
            return Err(waiting.error.clone());
        }
        return Ok(PublicStep {
            moved: true,
            more: true,
        });
    }
    if host.databases.get(id).is_none() {
        return Ok(PublicStep::default());
    }
    let turn = super::public::step(host, id).await.inspect_err(|error| {
        super::metrics::trace::failure("public", error);
        tracing::debug!(target: "lastdbd::log_sync", %error, "a received database is waiting");
    })?;
    Ok(PublicStep {
        moved: turn.received,
        more: turn.more,
    })
}

/// Sync a Direct Sync home until it stops. Until the owner completes normal DEV enrollment
/// it only syncs the databases it received.
pub async fn run(host: std::sync::Arc<Host>, stop: std::sync::Arc<std::sync::atomic::AtomicBool>) {
    // The status names the snapshot each database kept, before the first turn runs.
    for database in host.databases.all() {
        if let Some(snapshot) = crate::log_sync::known_snapshot(&host.home, &database.id) {
            host.cloud_sync.record_snapshot(&database.id, snapshot);
        }
    }
    super::service::serve(host, stop).await;
}

/// Discover whether a recovery identity has a direct-R2 DEV inventory.
/// Only a missing inventory permits the classic restore path.
///
/// # Errors
/// Returns discovery or verification failures.
pub async fn has_restore_inventory(seed: &[u8; 32]) -> Result<bool, String> {
    super::require_environment()?;
    let reader = super::DirectRead::new(&super::read_origin()?)?;
    crate::log_sync::personal::direct_snapshot::SnapshotScope::from_seed(seed)
        .discover(&reader)
        .await
        .map(|inventory| inventory.is_some())
}

/// Select DEV for an automatic restore into a fresh destination.
pub fn prepare_restore_environment(destination: &Path, dev_selected: bool) {
    super::startup::prepare_environment(destination, dev_selected);
}
