//! The one lane that uploads a snapshot while sync turns go on.
//!
//! A snapshot uploads tens of megabytes. Done inside a turn, it holds back every entry and
//! every acknowledgement for as long as the upload takes. A turn instead freezes the files at
//! the one instant when the spool is acknowledged (see `snapshot::run`) and hands the rest, the
//! hashing, the file uploads and the `snapshot` entry to this lane. Later sync turns trim the
//! covered log and reclaim obsolete files. The lane is a task that the turn starts and that ends
//! when its snapshot is done. There is at most one, so
//! there is one snapshot at a time. It has no timer and no queue.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

use tokio::task::JoinHandle;
use tracing::Instrument;

struct LaneEntry {
    id: u64,
    task: JoinHandle<()>,
}

type LaneMap = HashMap<PathBuf, LaneEntry>;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static LANES: LazyLock<Mutex<LaneMap>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Canonical lane key for one database's snapshot upload lane.
pub(super) fn key_for(home: &Path, database_id: &str) -> PathBuf {
    home.join("log-sync").join(database_id)
}

/// True while the snapshot upload lane for `lane_key` is running.
pub(super) fn busy_for(lane_key: &Path) -> bool {
    lock()
        .get(lane_key)
        .is_some_and(|entry| !entry.task.is_finished())
}

/// Start the lane for `lane_key` with `work`. The caller checked [`busy_for`] first.
pub(super) fn start_for(lane_key: &Path, work: impl FnOnce(u64) -> PinBoxFuture) {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let task = tokio::spawn(work(id).in_current_span());
    lock().insert(lane_key.to_path_buf(), LaneEntry { id, task });
}

pub(super) type PinBoxFuture = std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Mark lane `id` of `lane_key` finished before waking the sync loop, so the woken turn never
/// observes its own lane as still busy.
pub(super) fn finish_for(lane_key: &Path, id: u64) {
    let mut lanes = lock();
    if lanes.get(lane_key).is_some_and(|held| held.id == id) {
        lanes.remove(lane_key);
    }
}

/// End every active lane and wait until it is gone. The daemon calls this when it stops.
pub(crate) async fn stop() {
    let tasks: Vec<JoinHandle<()>> = lock().drain().map(|(_, entry)| entry.task).collect();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}

/// End every active lane belonging to `home` and wait until each is gone.
#[cfg(feature = "embedded")]
pub(crate) async fn stop_for_home(home: &Path) {
    let prefix = home.join("log-sync");
    let tasks: Vec<JoinHandle<()>> = {
        let mut lanes = lock();
        let keys: Vec<PathBuf> = lanes
            .keys()
            .filter(|key| key.starts_with(&prefix))
            .cloned()
            .collect();
        keys.into_iter()
            .filter_map(|key| lanes.remove(&key).map(|entry| entry.task))
            .collect()
    };
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}

fn lock() -> std::sync::MutexGuard<'static, LaneMap> {
    LANES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
