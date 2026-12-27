//! The one snapshot cut of the process. The turns of several databases run side by side, and the
//! store admits one cut and its upload at a time: a database that finds it taken waits its turn.

use std::collections::BTreeSet;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use fold_db::storage::disk_pack::NativeCloudWorkGuard;

/// The databases that found the slot taken. Each gets a turn when it is free.
static WAITING: LazyLock<Mutex<BTreeSet<String>>> = LazyLock::new(Mutex::default);

/// How often a first snapshot looks again. Nothing of its database goes up before it.
const LOOK_AGAIN: Duration = Duration::from_millis(250);

/// Held for the complete cut and its upload.
pub(super) struct Slot(Option<NativeCloudWorkGuard>);

impl Drop for Slot {
    fn drop(&mut self) {
        // Free first, so that a woken turn does not find it taken.
        drop(self.0.take());
        let waiting = std::mem::take(&mut *lock());
        for database_id in waiting {
            crate::log_sync::wake::wake_loop(&database_id);
        }
    }
}

/// Take the slot for `database_id`. `None` when another database has it: the turn goes on without
/// a snapshot, and the end of the other one starts the next turn. A `first` snapshot waits here.
pub(super) async fn take(database_id: &str, first: bool) -> Option<Slot> {
    loop {
        // Noted before the attempt, so a slot freed right after a refusal still wakes this one.
        lock().insert(database_id.to_owned());
        if let Ok(guard) = NativeCloudWorkGuard::acquire() {
            lock().remove(database_id);
            return Some(Slot(Some(guard)));
        }
        if !first {
            return None;
        }
        tokio::time::sleep(LOOK_AGAIN).await;
    }
}

fn lock() -> std::sync::MutexGuard<'static, BTreeSet<String>> {
    WAITING.lock().unwrap_or_else(PoisonError::into_inner)
}
