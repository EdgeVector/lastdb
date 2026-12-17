//! Owner-device direct R2 transport, kept opt-in until the DEV qualification passes.
//! Network readers and the durable writer outbox do not change the relay sync loop.
//! The shipping daemon never starts [`driver::DevDriver`].

mod driver;
mod metadata;
pub(in crate::log_sync) mod metrics;
mod navigation;
mod outbox;
mod read;
mod write;

pub use super::personal::direct_capture::{capture_owner_snapshot, CapturedOwnerSnapshot};
pub use super::personal::direct_snapshot::bootstrap::tail::{restore_dev_through, DevRestoredTail};
pub use super::personal::direct_snapshot::bootstrap::{
    restore_dev_base, DevRestorePermit, DevRestoredBase,
};
pub(crate) use super::personal::direct_snapshot::genesis::stage_dev_genesis_fixture;
pub use super::personal::direct_snapshot::genesis::{stage_dev_native_genesis, DevGenesisJournal};
pub use super::personal::direct_turn::{stage_dev_first_bundle, OwnerProgress, OwnerTurn};
pub use driver::{require_dev_root, DevDriver, DevDriverConfig, DevPaths, DevSchedule, DevStep};
pub use metadata::MetadataIntent;
pub use metrics::measure_exchange;
pub use navigation::{verify_floor, Navigation, NavigationCache, RosterUpdate};
pub(in crate::log_sync) use outbox::persist_new;
pub use outbox::{PendingBundle, PreparedBundle};
pub use read::{DirectRead, Downloaded, Fetch};
pub use write::{DirectWriter, WriteOutcome};
