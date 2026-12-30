//! Shared construction and step types for the direct-R2 DEV driver.

use std::path::PathBuf;
use std::time::Duration;

use app_identity_crypto::{SigningKey, VerifyingKey};

use super::write::DirectWriter;
use super::DirectRead;

/// Shortest time between two looks for news while someone is watching.
pub(super) const FOREGROUND: Duration = Duration::from_secs(5);

/// Spec-aligned DEV intervals. Metadata refresh is independent of bundle polling.
#[derive(Clone, Debug)]
pub struct DevSchedule {
    /// Active bundle polling while recent progress is observed.
    pub active: Duration,
    /// Short foreground mode for explicit DEV evaluation.
    pub foreground: Duration,
    /// Independent `latest`/`streams` refresh cadence.
    pub metadata: Duration,
    /// Upper bound for quiet exponential backoff between bundle turns.
    pub idle_max: Duration,
}

impl Default for DevSchedule {
    fn default() -> Self {
        Self {
            active: Duration::from_secs(30),
            foreground: FOREGROUND,
            metadata: Duration::from_secs(10 * 60),
            idle_max: Duration::from_secs(10 * 60),
        }
    }
}

/// Durable journals the coordinator owns for one disposable owner database.
#[derive(Clone, Debug)]
pub struct DevPaths {
    pub bundle_journal: PathBuf,
    pub cursor_file: PathBuf,
    pub metadata_journal: PathBuf,
}

/// One bounded coordinator step. Callers sleep using [`DevStep::wait`] before the next wake.
#[derive(Clone, Debug)]
pub struct DevStep {
    pub bundles: usize,
    /// Verified peer files held during this step. Their file cursors did not move.
    pub blocked: usize,
    pub wait: Duration,
    /// Same-stream clone collision: local staged work is preserved and writing stops.
    pub clone_conflict: bool,
}

impl DevStep {
    /// The database moved to another prefix. Go on there at once.
    pub(super) const MOVED: Self = Self {
        bundles: 0,
        blocked: 0,
        wait: Duration::ZERO,
        clone_conflict: false,
    };
}

/// Construction inputs for one disposable owner database under an absolute DEV root.
pub struct DevDriverConfig {
    pub database_id: String,
    pub read: DirectRead,
    pub write: DirectWriter,
    pub attachment_relay: String,
    pub paths: DevPaths,
    pub schedule: DevSchedule,
    pub signing_key: SigningKey,
    pub content_key: [u8; 32],
    /// Owner verifying key when reading a foreign owner prefix (accepted shares).
    pub owner_verify: Option<VerifyingKey>,
    /// Accepted share: skip owner-only inventory/registration assumptions.
    pub shared: bool,
}
