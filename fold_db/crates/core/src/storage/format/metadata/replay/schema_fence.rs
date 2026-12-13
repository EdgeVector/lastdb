//! Schema-level replay fence separating explicit drops and losing incompatible
//! declarations from the record-level `drop-winner` floor.
//!
//! Stored under `signed-replay-drop-winner:schema-fence:<sha256(schema)>`, this
//! row records the greatest `ReplayStamp` of an explicit `Change::Schema(Drop)`
//! or a losing incompatible schema declaration. Compatible intermediate schema
//! declarations strictly above this fence still merge cleanly into the winning
//! schema regardless of stream arrival order.

use super::{Metadata, ReplayStamp, Res, read_err};
use crate::schema::types::SchemaError;
use disk_format::kv as dk;
use lastdb_model::hex::sha256_hex;
use std::collections::BTreeSet;

/// Replay drop operation carrying its receipt identity, digest, and required
/// record-floor and schema-fence stamps.
pub(crate) struct SchemaReplayDrop<'a> {
    pub(crate) id: &'a [u8; 32],
    pub(crate) digest: &'a [u8; 32],
    pub(crate) stamp: &'a ReplayStamp,
    pub(crate) fence_stamp: &'a ReplayStamp,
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
    /// A missing fence is valid only when the schema has no drop floor. The
    /// current home format stores both rows for every drop or incompatible loser.
    pub(crate) async fn accept_replay_schema_fence(
        &self,
        schema: &str,
        stamp: &ReplayStamp,
    ) -> Res<bool> {
        let existing = self.replay_schema_fence(schema).await?;
        let prior_drop = self.replay_drop_winner(schema).await?;
        if existing.is_some() != prior_drop.is_some() {
            return Err(SchemaError::InvalidData(
                "schema drop winner and schema fence rows are inconsistent".into(),
            ));
        }
        if existing.as_ref().is_some_and(|prev| prev >= stamp) {
            return Ok(false);
        }
        let bytes = serde_json::to_vec(stamp).map_err(read_err)?;
        self.stage(vec![(schema_fence_key(schema), Some(bytes))])
            .await
            .map_err(read_err)
            .map(|()| true)
    }

    /// Lower a conflict-derived `drop-winner` floor when an earlier compatible
    /// declaration strictly above `schema-fence` lowers the live schema epoch.
    /// Never lowers `drop-winner` below `schema-fence`.
    pub(crate) async fn lower_replay_drop_schema(
        &self,
        schema: &str,
        epoch: &ReplayStamp,
    ) -> Res<bool> {
        let fence = self.replay_schema_fence(schema).await?;
        let drop_held = self.replay_drop_winner(schema).await?;
        if fence.is_some() != drop_held.is_some() {
            return Err(SchemaError::InvalidData(
                "schema drop winner and schema fence rows are inconsistent".into(),
            ));
        }
        let Some(fence) = fence else {
            return Ok(false);
        };
        let Some(drop_held) = drop_held else {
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

    /// Every recorded `drop-winner` and `schema-fence` stamp across all schemas in this store,
    /// used to exclude synthetic schema floor-delete stamps when scanning digest tombstones.
    pub(crate) async fn all_schema_drop_and_fence_stamps(&self) -> Res<BTreeSet<ReplayStamp>> {
        self.require_scope().map_err(read_err)?;
        let mut out = BTreeSet::new();
        for prefix in [
            format!("{}schema:", super::DROP_SLOT),
            dk::REPLAY_DROP_WINNER_SCHEMA_FENCE_PREFIX.to_owned(),
        ] {
            let (mut start, end) = super::exact_prefix_bounds(&prefix);
            loop {
                let rows = self
                    .store
                    .scan_range_paged(start.as_bytes(), end.as_bytes(), 512)
                    .await
                    .map_err(read_err)?;
                let has_more = rows.len() == 512;
                let last_key = rows
                    .last()
                    .and_then(|(k, _)| std::str::from_utf8(k).ok().map(str::to_owned));
                for (_, val) in rows {
                    let stamp = serde_json::from_slice::<ReplayStamp>(&val).map_err(read_err)?;
                    out.insert(stamp);
                }
                let Some(cursor) = last_key.filter(|_| has_more) else {
                    break;
                };
                start = format!("{cursor}\0");
            }
        }
        Ok(out)
    }

    /// SHA-256 record-address digests indexed under `replay/fields_schema/<space>:<digest>` for
    /// any record space other than `target_space`.
    pub(crate) async fn foreign_saved_replay_digests(
        &self,
        target_space: &str,
    ) -> Res<BTreeSet<String>> {
        self.require_scope().map_err(read_err)?;
        let prefix = dk::REPLAY_FIELDS_SCHEMA_PREFIX;
        let (mut start, end) = super::exact_prefix_bounds(prefix);
        let mut out = BTreeSet::new();
        loop {
            let rows = self
                .store
                .scan_range_paged(start.as_bytes(), end.as_bytes(), 512)
                .await
                .map_err(read_err)?;
            let has_more = rows.len() == 512;
            let last_key = rows
                .last()
                .and_then(|(k, _)| std::str::from_utf8(k).ok().map(str::to_owned));
            for (k, _) in rows {
                let Some(rest) = std::str::from_utf8(&k)
                    .ok()
                    .and_then(|s| s.strip_prefix(prefix))
                else {
                    continue;
                };
                if let Some((space, digest)) = rest.split_once(':') {
                    if space != target_space
                        && digest.len() == 64
                        && digest.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        out.insert(digest.to_owned());
                    }
                }
            }
            let Some(cursor) = last_key.filter(|_| has_more) else {
                break;
            };
            start = format!("{cursor}\0");
        }
        Ok(out)
    }
}
