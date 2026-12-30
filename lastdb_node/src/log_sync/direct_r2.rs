//! Direct Sync of owned databases. The daemon runs one transport for its home.
//! Public `any -> read` replicas use [`public`] on classic homes; they never enroll
//! or construct a writer.

pub mod auto;
mod driver;
mod driver_types;
mod enroll;
pub(in crate::log_sync) mod facts;
pub(in crate::log_sync) mod grant_publish;
mod inventory;
pub(in crate::log_sync) mod lookup;
mod member_driver;
mod metadata;
pub(in crate::log_sync) mod metrics;
mod navigation;
pub(in crate::log_sync) mod new_writer;
mod origin;
mod outbox;
pub(in crate::log_sync) mod paths;
pub(in crate::log_sync) mod public;
mod read;
pub(in crate::log_sync) mod reader;
mod registration;
pub(crate) mod service;
pub(in crate::log_sync) mod share;
mod startup;
mod supervisor;
mod write;

pub use super::personal::direct_snapshot::bootstrap::restore_dev_owner;
pub(super) use startup::flush;
pub(crate) use startup::{all_published, commit_move, move_offered, serves_link};
pub use startup::{mark_restored_home, require_environment, select_home, signed_dev_nightly_build};

pub use super::personal::direct_capture::{capture_owner_snapshot, CapturedOwnerSnapshot};
pub use super::personal::direct_first_bundle::stage_dev_first_bundle;
#[cfg(feature = "embedded")]
pub(crate) use super::personal::direct_snapshot::bootstrap::restore_dev_owner_from;
pub use super::personal::direct_snapshot::bootstrap::tail::{restore_dev_through, DevRestoredTail};
pub use super::personal::direct_snapshot::bootstrap::{
    restore_dev_base, DevRestorePermit, DevRestoredBase,
};
#[cfg(feature = "direct-r2-dev")]
pub(crate) use super::personal::direct_snapshot::genesis::stage_dev_genesis_fixture;
pub use super::personal::direct_snapshot::genesis::{stage_dev_native_genesis, DevGenesisJournal};
pub(in crate::log_sync) use super::personal::direct_turn::UnsettledWrite;
pub use super::personal::direct_turn::{OwnerProgress, OwnerTurn};
pub use driver::{require_dev_root, DevDriver};
pub use driver_types::{DevDriverConfig, DevPaths, DevSchedule, DevStep};
pub use metadata::MetadataIntent;
pub use metrics::measure_exchange;
pub use navigation::{verify_floor, Navigation, NavigationCache, RosterUpdate};
pub(crate) use origin::read_origin_for;
#[cfg(feature = "embedded")]
pub(crate) use origin::validate_read_origin;
pub use origin::{dev_read_origin, read_origin};
pub(in crate::log_sync) use outbox::persist_new;
pub use outbox::{PendingBundle, PreparedBundle};
pub use read::{DirectRead, Downloaded, Fetch};
pub(in crate::log_sync) use registration::Registration;
pub use supervisor::DevSupervisor;
pub(in crate::log_sync) use write::fetch_location_with;
pub(in crate::log_sync) use write::AdmissionError;
pub use write::{DirectWriter, WriteOutcome};

#[cfg(feature = "embedded")]
pub(crate) use service::{prepare_embedded, tick_embedded};

/// Database turns that run at once. Each can hold a file of a stream in memory.
const TURNS_AT_ONCE: usize = 4;
