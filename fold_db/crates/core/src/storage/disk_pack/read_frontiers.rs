//! Active main-frontier pins held by live [`super::read::ReadContext`] views.

use crate::platform::unpoison;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(in crate::storage) struct ActiveReadFrontiers {
    counts: Mutex<BTreeMap<u64, usize>>,
}

impl ActiveReadFrontiers {
    pub(in crate::storage::disk_pack) fn pin(self: &Arc<Self>, frontier: u64) -> ReadFrontierPin {
        let mut counts = unpoison(&self.counts);
        *counts.entry(frontier).or_insert(0) += 1;
        ReadFrontierPin {
            frontiers: Arc::clone(self),
            frontier,
        }
    }

    pub(in crate::storage) fn min_active_or(&self, fallback: u64) -> u64 {
        unpoison(&self.counts)
            .keys()
            .next()
            .copied()
            .map_or(fallback, |min_active| min_active.min(fallback))
    }
}

pub(in crate::storage::disk_pack) struct ReadFrontierPin {
    frontiers: Arc<ActiveReadFrontiers>,
    frontier: u64,
}

impl Drop for ReadFrontierPin {
    fn drop(&mut self) {
        let mut counts = unpoison(&self.frontiers.counts);
        if let Entry::Occupied(mut entry) = counts.entry(self.frontier) {
            if *entry.get() <= 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}
