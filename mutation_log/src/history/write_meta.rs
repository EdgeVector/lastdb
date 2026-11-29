//! Per record key, the ordered metadata of every write, for the creator of a record.

use crate::ids::{DeviceId, NodeKey};
use crate::payload::RecordPosition;

use super::VerifiedHistory;

/// Total order of positions: `(lamport, node_key, device_id)`.
pub(crate) type PosKey = (u64, NodeKey, DeviceId);

pub(crate) fn pos_key(position: RecordPosition) -> PosKey {
    (position.lamport, position.node_key, position.device_id)
}

/// Lightweight metadata of one write to a record key (no value bytes).
#[derive(Clone, Copy, Debug)]
pub(super) struct WriteMeta {
    pub(super) position: RecordPosition,
    pub(super) author: NodeKey,
    pub(super) tombstone: bool,
}

impl VerifiedHistory {
    pub(super) fn record_write_meta(&mut self, key: &(String, String), meta: WriteMeta) {
        self.write_meta
            .entry(key.clone())
            .or_default()
            .insert(pos_key(meta.position), meta);
    }

    /// Creator of the current live creation epoch for `key`: the earliest live
    /// write after the latest tombstone before the winner.
    pub(super) fn active_creator(
        &self,
        key: &(String, String),
    ) -> Option<(NodeKey, RecordPosition)> {
        let map = self.write_meta.get(key)?;
        let mut active = map.values().rev();
        let winner = active.next()?;
        if winner.tombstone {
            return Some((winner.author, winner.position));
        }
        let mut earliest = (winner.author, winner.position);
        for meta in active {
            if meta.tombstone {
                break;
            }
            earliest = (meta.author, meta.position);
        }
        Some(earliest)
    }
}
