//! After `remove_member`, Direct Sync must move the database once each grant ends.
//!
//! A snapshot taken while a grant is still in force lets that member follow the new
//! prefix. One taken after `until_ms` cuts them off: the relay no longer names the new
//! place to them. Outstanding deadlines stay on disk until a later prefix is confirmed.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::host::Host;
use crate::log_sync::direct_r2::OwnerProgress;
use crate::profile::private_fs as disk;

const FILE: &str = "member-cutoff-ms";
const LIMIT: usize = 8 * 1024;
static CUTOFF: Mutex<()> = Mutex::new(());

#[derive(Default, Serialize, Deserialize)]
struct State {
    dues: BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_at_ms: Option<u64>,
}

fn lock() -> std::sync::MutexGuard<'static, ()> {
    CUTOFF.lock().unwrap_or_else(PoisonError::into_inner)
}

fn path(home: &Path, database_id: &str) -> PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(FILE)
}

fn load(path: &Path) -> Result<State, String> {
    let Some(bytes) =
        disk::read_limited(path, LIMIT).map_err(|_| "cannot read the member-cutoff request")?
    else {
        return Ok(State::default());
    };
    if let Ok(state) = serde_json::from_slice::<State>(&bytes) {
        return Ok(state);
    }
    // Homes from the first cutoff write stored a single decimal deadline.
    match std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.trim().parse::<u64>().ok())
    {
        Some(due) => Ok(State {
            dues: BTreeSet::from([due]),
            pending_epoch: None,
            pending_at_ms: None,
        }),
        None => Err("invalid member-cutoff request".to_owned()),
    }
}

fn save(path: &Path, state: &State) -> Result<(), String> {
    if state.dues.is_empty() {
        return disk::remove_private(path)
            .map_err(|_| "cannot retire the member-cutoff request".to_owned());
    }
    let bytes = serde_json::to_vec(state).map_err(|_| "cannot encode the member-cutoff request")?;
    disk::write_private(path, &bytes)
        .map_err(|_| "cannot save the member-cutoff request".to_owned())
}

fn current_epoch(host: &Host, database_id: &str) -> Result<u64, String> {
    let personal = host.owned.default_id();
    let cursor = super::direct_r2::paths::journals(&host.home, database_id, personal).cursor_file;
    OwnerProgress::load(&cursor).map(|progress| progress.prefix_epoch)
}

fn snapshot_waiting(home: &Path, database_id: &str) -> bool {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(disk_format::layout::LOG_SYNC_SNAPSHOT_REQUEST_FILE)
        .is_file()
}

/// Remember that a snapshot is due once `until_ms` has passed. Keeps every outstanding deadline.
pub(crate) fn schedule(home: &Path, database_id: &str, until_ms: u64) -> Result<(), String> {
    let _guard = lock();
    let path = path(home, database_id);
    let mut state = load(&path)?;
    state.dues.insert(until_ms);
    save(&path, &state)
}

/// When a cutoff is due, ask for a snapshot and keep the request until the prefix moves.
/// Otherwise return when to look again.
pub(crate) fn poll(host: &Host, database_id: &str) -> Result<Option<u64>, String> {
    let _guard = lock();
    let path = path(&host.home, database_id);
    let mut state = load(&path)?;
    if state.dues.is_empty() {
        return Ok(None);
    }
    let now = super::chain_grant::now_ms();
    let epoch = current_epoch(host, database_id)?;
    if let Some(pending) = state.pending_epoch {
        if epoch > pending {
            // Drop only deadlines that had already passed when this snapshot was asked for.
            if let Some(at) = state.pending_at_ms {
                state.dues.retain(|&due| due > at);
            }
            state.pending_epoch = None;
            state.pending_at_ms = None;
            save(&path, &state)?;
        }
    }
    if state.dues.is_empty() {
        return Ok(None);
    }
    let Some(&due) = state.dues.iter().next() else {
        return Ok(None);
    };
    if due > now {
        return Ok(Some(due));
    }
    if state.pending_epoch.is_none() {
        state.pending_epoch = Some(epoch);
        state.pending_at_ms = Some(now);
        save(&path, &state)?;
    }
    if !snapshot_waiting(&host.home, database_id) {
        super::request_snapshot(host, Some(database_id))?;
        super::wake_loop(database_id);
    }
    // Keep looking until the prefix moves; an idle owner otherwise waits up to ten minutes.
    Ok(Some(now.saturating_add(1_000)))
}
