//! Schema-level replay fence separating explicit drops and losing incompatible
//! declarations from the record-level `drop-winner` floor.
//!
//! Stored under `signed-replay-drop-winner:schema-fence:<sha256(schema)>`, this
//! row records the greatest `ReplayStamp` of an explicit `Change::Schema(Drop)`
//! or a losing incompatible schema declaration. Compatible intermediate schema
//! declarations strictly above this fence still merge cleanly into the winning
//! schema regardless of stream arrival order.

use super::{read_err, Metadata, ReplayStamp, Res};
use disk_format::kv as dk;
use lastdb_model::hex::sha256_hex;

/// Replay drop operation carrying its receipt identity, digest, record floor
/// stamp, and optional schema-fence stamp (`Some(drop_stamp)` for explicit drops,
/// `Some(losing_stamp)` for incompatible replacements).
pub(crate) struct SchemaReplayDrop<'a> {
    pub(crate) id: &'a [u8; 32],
    pub(crate) digest: &'a [u8; 32],
    pub(crate) stamp: &'a ReplayStamp,
    pub(crate) fence_stamp: Option<&'a ReplayStamp>,
}

fn schema_fence_key(schema: &str) -> String {
    format!(
        "{}{}",
        dk::REPLAY_DROP_WINNER_SCHEMA_FENCE_PREFIX,
        sha256_hex(schema)
    )
}

impl Metadata {
    /// Greatest explicit schema drop or losing incompatible schema stamp.
    pub(crate) async fn replay_schema_fence(&self, schema: &str) -> Res<Option<ReplayStamp>> {
        self.require_scope().map_err(read_err)?;
        self.store
            .get(schema_fence_key(schema).as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
    }

    /// Stage a greater schema-fence stamp in the current write scope.
    ///
    /// On a format-16 home created before `schema-fence` existed, an existing
    /// `drop-winner` row represents the historical schema exclusion floor; keep
    /// it as a lower bound so writing a lower incompatible-loser stamp never
    /// weakens that boundary.
    pub(crate) async fn accept_replay_schema_fence(
        &self,
        schema: &str,
        stamp: &ReplayStamp,
    ) -> Res<bool> {
        let existing = self.replay_schema_fence(schema).await?;
        if existing.as_ref().is_some_and(|prev| prev >= stamp) {
            return Ok(false);
        }
        let next = match existing {
            Some(_) => stamp.clone(),
            None => match self.replay_drop_winner(schema).await? {
                Some(prior_drop) if &prior_drop > stamp => prior_drop,
                _ => stamp.clone(),
            },
        };
        let bytes = serde_json::to_vec(&next).map_err(read_err)?;
        self.stage(vec![(schema_fence_key(schema), Some(bytes))])
            .await
            .map_err(read_err)
            .map(|()| true)
    }

    /// Lower a conflict-derived `drop-winner` floor when an earlier compatible
    /// declaration strictly above `schema-fence` lowers the live schema epoch.
    /// Never lowers `drop-winner` below `schema-fence`, and never alters a
    /// pre-fence home that has no `schema-fence` row.
    pub(crate) async fn lower_replay_drop_schema(
        &self,
        schema: &str,
        epoch: &ReplayStamp,
    ) -> Res<bool> {
        let Some(fence) = self.replay_schema_fence(schema).await? else {
            return Ok(false);
        };
        let Some(drop_held) = self.replay_drop_winner(schema).await? else {
            return Ok(false);
        };
        let target = fence.max(epoch.clone());
        if drop_held <= target {
            return Ok(false);
        }
        let bytes = serde_json::to_vec(&target).map_err(read_err)?;
        let key = super::ReplayTarget::Schema(schema).key(super::DROP_SLOT);
        self.stage(vec![(key, Some(bytes))])
            .await
            .map_err(read_err)
            .map(|()| true)
    }
}
