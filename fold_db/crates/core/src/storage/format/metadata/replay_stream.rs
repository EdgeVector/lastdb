//! How far this node has applied each device stream of a signed log.
//!
//! One row per stream, in the metadata namespace beside the `signed-replay-*`
//! rows, so a snapshot of the namespace carries it. The row is written in the
//! same transaction that writes the record an entry changes. "Accepted" and
//! "applied" are one fact, and a restart replays nothing.

use super::{read_err, Metadata};
use crate::schema::types::SchemaError;

pub use disk_format::dto_store::ReplayStreamHeadRow as ReplayStreamHead;

type Res<T = ()> = Result<T, SchemaError>;

fn head_key(stream: &str) -> String {
    format!("{}{stream}", disk_format::kv::REPLAY_HEAD_PREFIX)
}

impl Metadata {
    pub(crate) async fn replay_stream_head(&self, stream: &str) -> Res<Option<ReplayStreamHead>> {
        self.require_scope().map_err(read_err)?;
        self.store
            .get(head_key(stream).as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
    }

    /// True when the store holds a stream head row other than the row of `stream`.
    pub(crate) async fn has_replay_stream_head_beside(&self, stream: &str) -> Res<bool> {
        self.require_scope().map_err(read_err)?;
        let (lower, upper) =
            lastdb_model::kind_partition::exact_prefix_bounds(disk_format::kv::REPLAY_HEAD_PREFIX);
        // Two rows are enough: at most one of them is the row of `stream`.
        let rows = self
            .store
            .scan_range_paged(lower.as_bytes(), upper.as_bytes(), 2)
            .await
            .map_err(read_err)?;
        let excepted = head_key(stream);
        Ok(rows
            .iter()
            .any(|(key, _)| key.as_slice() != excepted.as_bytes()))
    }

    pub(crate) async fn stage_replay_stream_head(
        &self,
        stream: &str,
        head: &ReplayStreamHead,
    ) -> Res {
        let bytes = serde_json::to_vec(head).map_err(read_err)?;
        self.stage(vec![(head_key(stream), Some(bytes))])
            .await
            .map_err(read_err)
    }
}
