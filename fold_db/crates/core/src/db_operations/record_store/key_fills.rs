//! The alternate keys a store is filling from its records, in memory.
//!
//! A read through a key that is being filled must wait: the entries of the
//! records the fill has not reached are not there yet. This is the list the
//! read looks at, and what the schema report shows.
//!
//! The list is never behind the store. A schema update marks its keys here
//! while it stages its work rows, before its transaction commits, so no read
//! sees the new key without the mark. A mark goes after the commit that ends
//! the fill. A read notes [`KeyFills::epoch`] before it takes its view and
//! reads again when the number moved: then no fill began or ended between the
//! view and the answer, and a key with no mark was complete in that view.

use crate::storage::format::records::KeyWork;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{watch, Notify};

/// The longest the worker sleeps without a wake.
const IDLE: Duration = Duration::from_secs(5);

/// How far the fill of one key is.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct KeyFillState {
    /// Records the fill walked.
    pub records_done: u64,
    /// Live records of the schema when the fill began. `None` until counted.
    pub records_total: Option<u64>,
}

pub struct KeyFills {
    filling: Mutex<HashMap<String, KeyFillState>>,
    epoch: watch::Sender<u64>,
    work: Notify,
    stopped: AtomicBool,
    /// Held by the worker for one step. A stop waits for it.
    step: tokio::sync::Mutex<()>,
}

impl Default for KeyFills {
    fn default() -> Self {
        Self {
            filling: Mutex::default(),
            epoch: watch::Sender::new(0),
            work: Notify::new(),
            stopped: AtomicBool::new(false),
            step: tokio::sync::Mutex::new(()),
        }
    }
}

impl KeyFills {
    fn filling(&self) -> MutexGuard<'_, HashMap<String, KeyFillState>> {
        self.filling
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn moved(&self) {
        self.epoch.send_modify(|epoch| *epoch += 1);
    }

    /// A number that moves each time a fill begins or ends.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        *self.epoch.borrow()
    }

    /// The progress of the fill of the key with this id. `None`: the key is ready.
    #[must_use]
    pub fn state(&self, id: &str) -> Option<KeyFillState> {
        self.filling().get(id).cloned()
    }

    /// Wait until [`Self::epoch`] is no longer `seen`, at most `limit`. `false` at the limit.
    pub async fn changed(&self, seen: u64, limit: Duration) -> bool {
        let mut epoch = self.epoch.subscribe();
        let moved = async {
            while *epoch.borrow_and_update() == seen {
                if epoch.changed().await.is_err() {
                    return false;
                }
            }
            true
        };
        tokio::time::timeout(limit, moved).await.unwrap_or(false)
    }

    /// Mark keys as filling. Called while their work rows are staged.
    pub(crate) fn mark(&self, rows: &[KeyWork]) {
        let mut filling = self.filling();
        for work in rows.iter().filter(|work| work.is_fill()) {
            filling.entry(work.id.clone()).or_default();
        }
        drop(filling);
        self.moved();
    }

    /// Make the list the fills among `rows`, the work rows of the store.
    pub(crate) fn reconcile(&self, rows: &[KeyWork]) {
        let next: HashMap<String, KeyFillState> = rows
            .iter()
            .filter(|work| work.is_fill())
            .map(|work| (work.id.clone(), progress(work)))
            .collect();
        let mut filling = self.filling();
        let same = filling.len() == next.len() && next.keys().all(|id| filling.contains_key(id));
        *filling = next;
        drop(filling);
        if !same {
            self.moved();
        }
    }

    pub(crate) fn progress(&self, work: &KeyWork) {
        if let Some(state) = self.filling().get_mut(&work.id) {
            *state = progress(work);
        }
    }

    /// The fill of this key ended, and its last write is committed.
    pub(crate) fn clear(&self, id: &str) {
        self.filling().remove(id);
        self.moved();
    }

    /// Wake the worker: a work row was committed.
    pub(crate) fn wake(&self) {
        self.work.notify_one();
    }

    /// Wait for a wake. `true` when there may be work.
    pub(crate) async fn idle(&self) -> bool {
        tokio::select! {
            () = self.work.notified() => true,
            () = tokio::time::sleep(IDLE) => !self.filling().is_empty(),
        }
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub(crate) async fn step(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.step.lock().await
    }

    /// Stop the worker and wait for the step it is in.
    pub(crate) async fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.work.notify_one();
        drop(self.step.lock().await);
    }
}

fn progress(work: &KeyWork) -> KeyFillState {
    KeyFillState {
        records_done: work.done,
        records_total: work.total,
    }
}
