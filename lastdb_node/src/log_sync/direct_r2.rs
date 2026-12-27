//! Explicit DEV owned-database sync. The daemon runs one transport for its home.
//! Public `any -> read` replicas use [`public`] on classic homes; they never enroll
//! or construct a writer.

mod driver;
mod driver_types;
mod enroll;
pub(in crate::log_sync) mod facts;
pub(in crate::log_sync) mod grant_publish;
mod inventory;
pub(in crate::log_sync) mod lookup;
mod member_driver;
pub(in crate::log_sync) mod member_enroll;
mod metadata;
pub(in crate::log_sync) mod metrics;
mod navigation;
mod outbox;
pub(in crate::log_sync) mod paths;
pub(in crate::log_sync) mod public;
mod read;
mod registration;
pub(crate) mod service;
mod startup;
mod supervisor;
mod write;

pub use super::personal::direct_snapshot::bootstrap::restore_dev_owner;
pub(super) use startup::flush;
pub use startup::{
    mark_restored_home, require_dev_build, run_node, select_home, signed_dev_nightly_build,
    start_node,
};

pub use super::personal::direct_capture::{capture_owner_snapshot, CapturedOwnerSnapshot};
pub use super::personal::direct_snapshot::bootstrap::tail::{restore_dev_through, DevRestoredTail};
pub use super::personal::direct_snapshot::bootstrap::{
    restore_dev_base, DevRestorePermit, DevRestoredBase,
};
pub(crate) use super::personal::direct_snapshot::genesis::stage_dev_genesis_fixture;
pub use super::personal::direct_snapshot::genesis::{stage_dev_native_genesis, DevGenesisJournal};
pub use super::personal::direct_turn::{stage_dev_first_bundle, OwnerProgress, OwnerTurn};
pub use driver::{require_dev_root, DevDriver};
pub use driver_types::{DevDriverConfig, DevPaths, DevSchedule, DevStep};
pub use metadata::MetadataIntent;
pub use metrics::measure_exchange;
pub use navigation::{verify_floor, Navigation, NavigationCache, RosterUpdate};
pub(in crate::log_sync) use outbox::persist_new;
pub use outbox::{PendingBundle, PreparedBundle};
pub use read::{DirectRead, Downloaded, Fetch};
pub use supervisor::DevSupervisor;
pub use write::{DirectWriter, WriteOutcome};

/// Resolve the configured DEV direct R2 read origin from runtime config.
///
/// Checks `LASTDB_DIRECT_R2_READ_ORIGIN` first, then `direct_r2_read_origin`
/// in `LASTDB_DEV_ENVIRONMENTS_JSON` / `LASTDB_DEV_ENVIRONMENTS_FILE` /
/// `~/.config/lastdb/dev-environments.json`.
///
/// # Errors
/// Fails when no DEV direct R2 read origin is configured or the value is not a
/// valid HTTPS origin.
pub fn dev_read_origin() -> Result<String, String> {
    let raw = std::env::var("LASTDB_DIRECT_R2_READ_ORIGIN")
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_owned())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            let configured = crate::profile::endpoints::direct_r2_read_origin_for(
                crate::profile::endpoints::Environment::Dev,
            )
            .trim()
            .trim_end_matches('/');
            (!configured.is_empty()).then(|| configured.to_owned())
        })
        .ok_or_else(|| {
            crate::profile::endpoints::dev_setting_not_configured(
                crate::profile::endpoints::Environment::Dev,
                "direct_r2_read_origin (or LASTDB_DIRECT_R2_READ_ORIGIN)",
            )
        })?;
    let url = reqwest::Url::parse(&raw).map_err(|_| "invalid direct R2 read origin")?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err("direct R2 reads require a dedicated HTTPS origin".into());
    }
    Ok(raw)
}
