//! What this node knows about its newest snapshot, for `lastdb status`.
//!
//! `snapshot-known.json` is written beside `snapshot-last.json` when this device publishes a
//! snapshot, and when a restore installs one. The daemon reads the personal database's at boot,
//! so the status names the snapshot without a call to the relay. It is not part of the store,
//! and its relay and sequence also protect catch-up from installing an older snapshot. A shared
//! database keeps its own in its folder; the node's status names only the personal database's.
//!
//! A refused snapshot is remembered here too, in memory only, by home and database: after a
//! relay refuses a file for its size, no new attempt starts for [`RETRY`] unless a person asks
//! for one, because each attempt freezes the files and hashes all of them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use mutation_log::{SnapshotThrough, StreamId};

use super::snapshot_state::file_of;
use super::Ctx;
use crate::host::cloud_sync::{SnapshotState, SnapshotStatus};
use crate::profile::private_fs as disk;

const FILE: &str = disk_format::layout::LOG_SYNC_SNAPSHOT_KNOWN_FILE;
const LIMIT: usize = 64 * 1024;
/// How long a snapshot that a relay refused for size waits before the next automatic attempt.
const RETRY: Duration = Duration::from_secs(10 * 60);

type RefusedMap = HashMap<(PathBuf, String), (Instant, String)>;

static REFUSED: LazyLock<Mutex<RefusedMap>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// The facts of one snapshot, as the entry and its manifest name them.
pub(super) struct Taken<'a> {
    pub(super) state: SnapshotState,
    pub(super) relay_base: &'a str,
    pub(super) taken_at_ms: u64,
    pub(super) files: usize,
    pub(super) bytes: u64,
    pub(super) manifest_blob_id: &'a str,
    pub(super) seq: u64,
    pub(super) through: &'a [SnapshotThrough],
    pub(super) device: StreamId,
}

/// Keep the snapshot on disk and in the status of the node. A failure to write is logged and
/// does not fail the snapshot: the relay already holds it.
pub(super) fn record(ctx: &Ctx<'_>, taken: &Taken<'_>) {
    let status = SnapshotStatus {
        state: taken.state,
        taken_at_ms: Some(taken.taken_at_ms),
        files: Some(taken.files as u64),
        bytes: Some(taken.bytes),
        relay: Some(origin(taken.relay_base)),
        manifest_blob_id: Some(taken.manifest_blob_id.to_owned()),
        last_seq: Some(
            taken
                .through
                .iter()
                .find(|position| position.owner_stream() == Some(taken.device))
                .map_or(0, |position| position.seq),
        ),
        seq: Some(taken.seq),
        streams: Some(taken.through.len() as u64),
        message: None,
    };
    let path = file_of(&ctx.host.home, &ctx.database_id, FILE);
    // A newer node may have written a state whose meaning we do not know.
    // Preserve that file until a compatible reader can interpret it.
    if known_checked(&ctx.host.home, &ctx.database_id).is_err() {
        tracing::warn!(target: "lastdbd::log_sync", "preserving unreadable snapshot status; a newer LastDB may be required");
        return;
    }
    let file = crate::host::cloud_sync::disk_convert::snapshot_to_disk(&status);
    let written = serde_json::to_vec(&file)
        .map_err(|error| error.to_string())
        .and_then(|bytes| disk::write_private(&path, &bytes).map_err(|error| error.to_string()));
    if let Err(error) = written {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the snapshot record for status could not be saved");
    }
    clear_refusal(&ctx.host.home, &ctx.database_id);
    ctx.host
        .cloud_sync
        .record_snapshot(&ctx.database_id, status);
}

/// Show `state` as the snapshot state of the database in the status of the node.
pub(super) fn mark(ctx: &Ctx<'_>, state: SnapshotState, message: Option<String>) {
    ctx.host
        .cloud_sync
        .mark_snapshot(&ctx.database_id, state, message);
}

/// The snapshot recorded in `home` for the database `database_id`, if any.
pub(crate) fn known(home: &Path, database_id: &str) -> Option<SnapshotStatus> {
    known_checked(home, database_id).ok().flatten()
}

/// Read the durable snapshot floor without treating an unreadable state as absent.
pub(super) fn known_checked(
    home: &Path,
    database_id: &str,
) -> Result<Option<SnapshotStatus>, String> {
    let Some(bytes) = disk::read_limited(&file_of(home, database_id, FILE), LIMIT)
        .map_err(|error| format!("cannot read snapshot status: {error}"))?
    else {
        return Ok(None);
    };
    let file = serde_json::from_slice::<disk_format::dto_sync::SnapshotKnownFile>(&bytes)
        .map_err(|error| format!("cannot read snapshot status: {error}"))?;
    Ok(Some(
        crate::host::cloud_sync::disk_convert::snapshot_from_disk(file),
    ))
}

/// The origin (scheme, host and port) of a relay URL. Another URL form is kept as it is.
pub(super) fn origin(base: &str) -> String {
    reqwest::Url::parse(base).map_or_else(
        |_| base.to_owned(),
        |url| url.origin().ascii_serialization(),
    )
}

/// True when a saved snapshot record belongs to the same relay origin as `relay_base`.
pub(super) fn same_relay(ctx: &Ctx<'_>, relay_base: &str, saved_relay: Option<&str>) -> bool {
    let want = origin(relay_base);
    match saved_relay {
        Some(saved) => saved == want,
        None => known(&ctx.host.home, &ctx.database_id)
            .and_then(|status| status.relay)
            .is_some_and(|saved| saved == want),
    }
}

/// The relay refused the snapshot: show `message` in the status and hold off new automatic
/// attempts for [`RETRY`].
pub(super) fn refused(ctx: &Ctx<'_>, message: &str) {
    tracing::warn!(target: "lastdbd::log_sync", %message, "snapshot cannot be published");
    lock().insert(
        (ctx.host.home.clone(), ctx.database_id.clone()),
        (Instant::now(), message.to_owned()),
    );
    mark(ctx, SnapshotState::Blocked, Some(message.to_owned()));
}

/// The durable resting state for `database_id` (never `InProgress` or `Blocked`), derived from
/// `snapshot-known.json` or `snapshot-last.json` so a failed or unchanged retry never poisons
/// status with an earlier transient `Blocked` state.
pub(super) fn resting_state(home: &Path, database_id: &str) -> (SnapshotState, Option<String>) {
    if let Some(saved) = known(home, database_id) {
        if matches!(
            saved.state,
            SnapshotState::Published | SnapshotState::Installed
        ) {
            return (saved.state, None);
        }
    }
    if super::snapshot_state::load_last(home, database_id)
        .ok()
        .flatten()
        .is_some()
    {
        return (SnapshotState::Published, None);
    }
    (SnapshotState::None, None)
}

/// The message of a refusal of a snapshot of `database_id` that is still recent for `home`, so no
/// attempt should start yet.
pub(super) fn waiting(home: &Path, database_id: &str) -> Option<String> {
    lock()
        .get(&(home.to_path_buf(), database_id.to_owned()))
        .filter(|(at, _)| at.elapsed() < RETRY)
        .map(|(_, message)| message.clone())
}

/// True when a previous snapshot attempt for `database_id` in `home` was refused by the relay for
/// size and no snapshot has been published or verified since.
pub(super) fn has_refusal(home: &Path, database_id: &str) -> bool {
    lock().contains_key(&(home.to_path_buf(), database_id.to_owned()))
}

pub(super) fn clear_refusal(home: &Path, database_id: &str) {
    lock().remove(&(home.to_path_buf(), database_id.to_owned()));
}

fn lock() -> std::sync::MutexGuard<'static, RefusedMap> {
    REFUSED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
