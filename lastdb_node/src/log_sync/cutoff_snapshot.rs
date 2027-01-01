//! After `remove_member`, Direct Sync must move the database once that member's access ends.
//!
//! A snapshot taken while a grant is still in force lets that member follow the new
//! prefix. One taken after access ends cuts them off: the relay no longer names the new
//! place to them. The obligation comes from the signed grant book on every owner turn.
//! This file only remembers how far this device's own prefix opens have covered.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use mutation_log::{GrantBook, Grantee, Role};
use serde::{Deserialize, Serialize};

use crate::profile::private_fs as disk;

const FILE: &str = "member-cutoff-ms";
const LIMIT: usize = 8 * 1024;
/// Owner clocks may run a few seconds ahead of the relay clock that ends a grant.
const SKEW_MS: u64 = 5_000;
/// Look again soon while a post-deadline open is still owed.
const AGAIN: Duration = Duration::from_secs(1);
static CUTOFF: Mutex<()> = Mutex::new(());

#[derive(Default, Serialize, Deserialize)]
struct State {
    #[serde(default)]
    covered_ms: u64,
}

/// Whether a post-deadline prefix open is due, and when to look again.
#[derive(Default)]
pub(crate) struct Cutoff {
    pub due: bool,
    pub again: Option<Duration>,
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
        disk::read_limited(path, LIMIT).map_err(|_| "cannot read the member-cutoff watermark")?
    else {
        return Ok(State::default());
    };
    if let Ok(state) = serde_json::from_slice::<State>(&bytes) {
        return Ok(state);
    }
    // Older builds stored deadlines here. Treat them as uncovered; the grant book
    // recreates the obligation.
    Ok(State::default())
}

fn save(path: &Path, state: &State) -> Result<(), String> {
    if state.covered_ms == 0 {
        return disk::remove_private(path)
            .map_err(|_| "cannot clear the member-cutoff watermark".to_owned());
    }
    let bytes =
        serde_json::to_vec(state).map_err(|_| "cannot encode the member-cutoff watermark")?;
    disk::write_private(path, &bytes)
        .map_err(|_| "cannot save the member-cutoff watermark".to_owned())
}

/// How far this device's own prefix opens have covered ended removals.
pub(crate) fn covered(home: &Path, database_id: &str) -> Result<u64, String> {
    let _guard = lock();
    Ok(load(&path(home, database_id))?.covered_ms)
}

/// After this device opens a prefix that it started at `started_ms`, cover removals
/// that had already ended by then (minus clock skew).
pub(crate) fn cover(home: &Path, database_id: &str, started_ms: u64) -> Result<(), String> {
    let _guard = lock();
    let path = path(home, database_id);
    let mut state = load(&path)?;
    let covered = started_ms.saturating_sub(SKEW_MS);
    if covered <= state.covered_ms {
        return Ok(());
    }
    state.covered_ms = covered;
    save(&path, &state)
}

/// Removals still owed a prefix opened after their access ended.
pub(crate) fn pending(book: &GrantBook, covered_ms: u64, now: u64) -> Cutoff {
    let mut out = Cutoff::default();
    for newest in book.newest() {
        if !newest
            .body
            .renew_until_ms
            .is_some_and(|renew| renew <= newest.granted_at_ms)
        {
            continue;
        }
        let end = match &newest.body.grantee {
            Grantee::Member(key) => book.state().end_of(key, Role::Read).unwrap_or(0),
            Grantee::Any => book.state().any_end().unwrap_or(0),
        };
        if end <= covered_ms {
            continue;
        }
        let at = end.saturating_add(SKEW_MS);
        let wait = if at <= now {
            out.due = true;
            AGAIN
        } else {
            Duration::from_millis(at - now)
        };
        out.again = Some(out.again.map_or(wait, |held| held.min(wait)));
    }
    out
}
