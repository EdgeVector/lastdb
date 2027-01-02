//! In-memory attached-file transfer progress for the app API.
//!
//! Each request owns one transfer row (by id). Rows still report by plaintext
//! content SHA-256: overlapping transfers of the same SHA keep separate
//! lifecycles, and polls aggregate them into one row per file. Counters report
//! sealed attachment bytes on the Direct Sync `attachment/*` path. Finished
//! rows stay briefly so a poll can observe completion.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use lastdb_api::{FileTransferProgress, TransferDirection, TransferState, TransfersProgressReply};

/// How long a finished row stays visible to polls.
const LINGER: Duration = Duration::from_secs(60);
/// Cap on finished rows so a daemon that never polls still stays bounded.
const MAX_FINISHED: usize = 64;

tokio::task_local! {
    static ACTIVE: u64;
}

fn active_id() -> Option<u64> {
    ACTIVE.try_with(|id| *id).ok()
}

#[derive(Clone)]
struct Slot {
    sha: String,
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
    id: u64,
    ended: bool,
}

impl Watch {
    pub(crate) fn start(
        sha: &str,
        direction: TransferDirection,
        bytes_total: u64,
        chunks_total: Option<u64>,
    ) -> Self {
        let id = begin(sha, direction, bytes_total, chunks_total);
        Self { id, ended: false }
    }

    /// Run `future` while blob transfers report against this watch.
    pub(crate) async fn scope<F: Future>(&self, future: F) -> F::Output {
        ACTIVE.scope(self.id, future).await
    }

    pub(crate) fn end(&mut self, ok: bool) {
        if !self.ended {
            finish(self.id, ok);
            self.ended = true;
        }
    }

    /// Expand totals after the sealed manifest names the remaining chunks.
    pub(crate) fn set_totals(&self, bytes_total: u64, chunks_total: Option<u64>) {
        let mut slots = slots();
        let Some(slot) = slots.get_mut(&self.id) else {
            return;
        };
        if slot.state != TransferState::Transferring {
            return;
        }
        slot.bytes_total = slot.bytes_total.max(bytes_total);
        if let Some(total) = chunks_total {
            slot.chunks_total = Some(slot.chunks_total.unwrap_or(0).max(total));
            if slot.chunks_done.is_none() {
                slot.chunks_done = Some(0);
            }
        }
        slot.bytes_done = slot.bytes_done.min(slot.bytes_total);
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// Start a transfer row owned by a unique id.
fn begin(
    sha: &str,
    direction: TransferDirection,
    bytes_total: u64,
    chunks_total: Option<u64>,
) -> u64 {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    if !relay_protocol::is_hex64(sha) {
        return id;
    }
    let mut map = slots();
    expire_in(&mut map);
    map.insert(
        id,
        Slot {
            sha: sha.to_owned(),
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
    id
}

/// The current blob starts after `blob_base` sealed bytes of this file.
pub(crate) fn begin_blob(blob_base: u64) {
    let Some(id) = active_id() else {
        return;
    };
    let mut slots = slots();
    let Some(slot) = slots.get_mut(&id) else {
        return;
    };
    if slot.state != TransferState::Transferring {
        return;
    }
    slot.blob_base = blob_base;
    slot.bytes_done = blob_base.min(slot.bytes_total);
}

/// Update sealed bytes moved inside the current blob (`blob_done` of that blob).
pub(crate) fn blob_progress(blob_done: u64) {
    let Some(id) = active_id() else {
        return;
    };
    let mut slots = slots();
    let Some(slot) = slots.get_mut(&id) else {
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
pub(crate) fn chunk_done() {
    let Some(id) = active_id() else {
        return;
    };
    let mut slots = slots();
    let Some(slot) = slots.get_mut(&id) else {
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
fn finish(id: u64, ok: bool) {
    let mut map = slots();
    if let Some(slot) = map.get_mut(&id) {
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
///
/// Overlapping owners of the same SHA collapse to one row so the API stays one
/// file per entry while each request keeps its own lifecycle.
pub(crate) fn reply(sha: Option<&str>) -> TransfersProgressReply {
    let mut map = slots();
    expire_in(&mut map);
    let mut by_sha: HashMap<&str, Vec<&Slot>> = HashMap::new();
    for slot in map.values() {
        if sha.is_none_or(|want| slot.sha == want) {
            by_sha.entry(slot.sha.as_str()).or_default().push(slot);
        }
    }
    let mut transfers: Vec<_> = by_sha
        .into_iter()
        .map(|(key, group)| aggregate(key, &group))
        .collect();
    transfers.sort_by(|a, b| a.sha.cmp(&b.sha));
    TransfersProgressReply { transfers }
}

fn aggregate(sha: &str, group: &[&Slot]) -> FileTransferProgress {
    let slot = group
        .iter()
        .copied()
        .filter(|slot| slot.state == TransferState::Transferring)
        .max_by_key(|slot| slot.bytes_done)
        .or_else(|| {
            group
                .iter()
                .copied()
                .max_by_key(|slot| slot.finished_at.unwrap_or(Instant::now()))
        })
        .expect("aggregate group is non-empty");
    FileTransferProgress {
        sha: sha.to_owned(),
        direction: slot.direction,
        bytes_done: slot.bytes_done,
        bytes_total: slot.bytes_total,
        chunks_done: slot.chunks_done,
        chunks_total: slot.chunks_total,
        state: slot.state,
    }
}

fn expire_in(map: &mut HashMap<u64, Slot>) {
    let now = Instant::now();
    map.retain(|_, slot| match slot.finished_at {
        Some(at) => now.duration_since(at) < LINGER,
        None => true,
    });
    let mut finished: Vec<_> = map
        .iter()
        .filter_map(|(id, slot)| slot.finished_at.map(|at| (at, *id)))
        .collect();
    if finished.len() <= MAX_FINISHED {
        return;
    }
    finished.sort_by_key(|(at, _)| *at);
    let drop = finished.len() - MAX_FINISHED;
    for (_, id) in finished.into_iter().take(drop) {
        map.remove(&id);
    }
}

fn slots() -> std::sync::MutexGuard<'static, HashMap<u64, Slot>> {
    static SLOTS: OnceLock<Mutex<HashMap<u64, Slot>>> = OnceLock::new();
    SLOTS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
