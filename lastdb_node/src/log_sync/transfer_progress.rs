//! In-memory attached-file transfer progress for the app API.
//!
//! Rows are keyed by the plaintext content SHA-256. Counters report sealed
//! attachment bytes on the Direct Sync `attachment/*` path. Finished rows stay
//! briefly so a poll can observe completion.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use lastdb_api::{FileTransferProgress, TransferDirection, TransferState, TransfersProgressReply};

/// How long a finished row stays visible to polls.
const LINGER: Duration = Duration::from_secs(60);
/// Cap on finished rows so a daemon that never polls still stays bounded.
const MAX_FINISHED: usize = 64;

tokio::task_local! {
    static ACTIVE: String;
}

/// Run `future` while blob transfers report against content SHA-256 `sha`.
pub(crate) async fn scope<F: Future>(sha: &str, future: F) -> F::Output {
    ACTIVE.scope(sha.to_owned(), future).await
}

/// Content SHA-256 of the transfer this task is reporting, when set.
pub(crate) fn active_sha() -> Option<String> {
    ACTIVE.try_with(Clone::clone).ok()
}

#[derive(Clone)]
struct Slot {
    direction: TransferDirection,
    bytes_done: u64,
    bytes_total: u64,
    chunks_done: Option<u64>,
    chunks_total: Option<u64>,
    state: TransferState,
    /// Base sealed bytes already counted before the current blob.
    blob_base: u64,
    finished_at: Option<Instant>,
}

/// Owns one transfer row. Drop marks a still-transferring row failed so a
/// cancelled read or write cannot leave progress stuck.
#[must_use]
pub(crate) struct Watch {
    sha: String,
    ended: bool,
}

impl Watch {
    pub(crate) fn start(
        sha: &str,
        direction: TransferDirection,
        bytes_total: u64,
        chunks_total: Option<u64>,
    ) -> Self {
        begin(sha, direction, bytes_total, chunks_total);
        Self {
            sha: sha.to_owned(),
            ended: false,
        }
    }

    pub(crate) fn end(&mut self, ok: bool) {
        if !self.ended {
            finish(&self.sha, ok);
            self.ended = true;
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// Start or replace a transfer row for `sha`.
fn begin(sha: &str, direction: TransferDirection, bytes_total: u64, chunks_total: Option<u64>) {
    if !relay_protocol::is_hex64(sha) {
        return;
    }
    let mut map = slots();
    expire_in(&mut map);
    map.insert(
        sha.to_owned(),
        Slot {
            direction,
            bytes_done: 0,
            bytes_total,
            chunks_done: chunks_total.map(|_| 0),
            chunks_total,
            state: TransferState::Transferring,
            blob_base: 0,
            finished_at: None,
        },
    );
}

/// The current blob starts after `blob_base` sealed bytes of this file.
pub(crate) fn begin_blob(sha: &str, blob_base: u64) {
    let mut slots = slots();
    let Some(slot) = slots.get_mut(sha) else {
        return;
    };
    if slot.state != TransferState::Transferring {
        return;
    }
    slot.blob_base = blob_base;
    slot.bytes_done = blob_base.min(slot.bytes_total);
}

/// Update sealed bytes moved inside the current blob (`blob_done` of that blob).
pub(crate) fn blob_progress(sha: &str, blob_done: u64) {
    let mut slots = slots();
    let Some(slot) = slots.get_mut(sha) else {
        return;
    };
    if slot.state != TransferState::Transferring {
        return;
    }
    slot.bytes_done = slot
        .blob_base
        .saturating_add(blob_done)
        .min(slot.bytes_total);
}

/// One chunk envelope (or the single-blob file) finished.
pub(crate) fn chunk_done(sha: &str) {
    let mut slots = slots();
    let Some(slot) = slots.get_mut(sha) else {
        return;
    };
    if slot.state != TransferState::Transferring {
        return;
    }
    if let Some(done) = slot.chunks_done.as_mut() {
        *done = done.saturating_add(1);
        if let Some(total) = slot.chunks_total {
            *done = (*done).min(total);
        }
    }
    slot.bytes_done = slot.blob_base.max(slot.bytes_done).min(slot.bytes_total);
}

/// Mark the transfer finished.
fn finish(sha: &str, ok: bool) {
    let mut map = slots();
    if let Some(slot) = map.get_mut(sha) {
        if slot.state == TransferState::Transferring {
            if ok {
                slot.bytes_done = slot.bytes_total;
                if let (Some(done), Some(total)) = (slot.chunks_done.as_mut(), slot.chunks_total) {
                    *done = total;
                }
                slot.state = TransferState::Complete;
            } else {
                slot.state = TransferState::Failed;
            }
            slot.finished_at = Some(Instant::now());
        }
    }
    expire_in(&mut map);
}

/// Active and lingering transfers, optionally filtered by content SHA-256.
pub(crate) fn reply(sha: Option<&str>) -> TransfersProgressReply {
    let mut map = slots();
    expire_in(&mut map);
    let mut transfers: Vec<_> = map
        .iter()
        .filter(|(key, _)| sha.is_none_or(|want| key.as_str() == want))
        .map(|(key, slot)| FileTransferProgress {
            sha: key.clone(),
            direction: slot.direction,
            bytes_done: slot.bytes_done,
            bytes_total: slot.bytes_total,
            chunks_done: slot.chunks_done,
            chunks_total: slot.chunks_total,
            state: slot.state,
        })
        .collect();
    transfers.sort_by(|a, b| a.sha.cmp(&b.sha));
    TransfersProgressReply { transfers }
}

fn expire_in(map: &mut HashMap<String, Slot>) {
    let now = Instant::now();
    map.retain(|_, slot| match slot.finished_at {
        Some(at) => now.duration_since(at) < LINGER,
        None => true,
    });
    let mut finished: Vec<_> = map
        .iter()
        .filter_map(|(sha, slot)| slot.finished_at.map(|at| (at, sha.clone())))
        .collect();
    if finished.len() <= MAX_FINISHED {
        return;
    }
    finished.sort_by_key(|(at, _)| *at);
    let drop = finished.len() - MAX_FINISHED;
    for (_, sha) in finished.into_iter().take(drop) {
        map.remove(&sha);
    }
}

fn slots() -> std::sync::MutexGuard<'static, HashMap<String, Slot>> {
    static SLOTS: OnceLock<Mutex<HashMap<String, Slot>>> = OnceLock::new();
    SLOTS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
