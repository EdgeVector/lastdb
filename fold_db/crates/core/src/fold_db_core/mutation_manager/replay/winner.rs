//! Read the stamp that won the fields of one record, seed restored clocks, and bound local stamps.

use super::super::write_records::PreparedGroup;
use super::{slots_of, MutationManager};
use crate::schema::types::{KeyValue, Mutation, MutationType};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayStamp, ReplayTarget, SchemaReplayFieldWinners, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};
use std::sync::Arc;

impl MutationManager {
    /// Per-field replay winners for `schema` in the current replay scope.
    pub async fn replay_schema_field_winners(
        &self,
        schema: &str,
    ) -> Result<SchemaReplayFieldWinners, SchemaError> {
        self.db_ops
            .metadata()
            .replay_schema_field_winners(schema)
            .await
    }

    /// Stage updated per-field replay winners for `schema` in the current replay scope.
    pub async fn stage_replay_schema_field_winners(
        &self,
        schema: &str,
        winners: &SchemaReplayFieldWinners,
    ) -> Result<(), SchemaError> {
        self.db_ops
            .metadata()
            .stage_replay_schema_field_winners(schema, winners)
            .await
    }

    /// The stamp of the newest write of the fields of the record at `key` in `schema`,
    /// or `None` when no captured or applied write has one. `key` is the primary key: the
    /// hash, and the range in a range schema. An unknown or blocked schema has none.
    pub async fn replay_winner_of(
        &self,
        schema: &str,
        key: &KeyValue,
    ) -> Result<Option<ReplayStamp>, SchemaError> {
        transaction::scope(self.db_ops.native_runtime(), async {
            let Some(schema) = self.resolve_replay_schema(schema).await? else {
                return Ok(None);
            };
            let address = self.replay_record_address(&schema, key)?;
            self.db_ops
                .metadata()
                .replay_winner(ReplayTarget::Record(&address))
                .await
        })
        .await
    }

    /// Seed this node's author clock after adopting a restored snapshot so local writes
    /// start strictly above `floor_ms` and the restored store's `LOCAL_AUTHOR_KEY` floor
    /// (clamped by `local_ceiling_ms` on non-owner member nodes).
    pub async fn seed_restored_author_clock(
        &self,
        floor_ms: u64,
        local_ceiling_ms: Option<u64>,
    ) -> Result<(), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        runtime
            .replay_accepted(transaction::scope(Arc::clone(&runtime), async {
                let local_floor = metadata.local_author_clock_floor_ms().await?;
                let local_floor = local_ceiling_ms.map_or(local_floor, |max| local_floor.min(max));
                let combined = floor_ms.max(local_floor);
                if combined > 0 {
                    self.observe_replay_time(combined).await?;
                }
                Ok::<(), SchemaError>(())
            }))
            .await
    }

    /// Greatest `ordering_ms` among existing replay-winner rows that a local write batch
    /// will stamp, so local writes advance strictly above any existing LWW winner.
    pub(in crate::fold_db_core::mutation_manager) async fn existing_winner_floor(
        &self,
        groups: &[PreparedGroup],
        mutations: &[Mutation],
    ) -> Result<Option<u64>, SchemaError> {
        let metadata = self.db_ops.metadata();
        let mut floor: Option<u64> = None;
        let mut bump = |stamp: Option<ReplayStamp>| {
            if let Some(held) = stamp {
                floor = Some(floor.map_or(held.ordering_ms, |cur| cur.max(held.ordering_ms)));
            }
        };
        for group in groups {
            for rec in &group.records {
                let target = ReplayTarget::Record(rec.address.as_str());
                let mutation = &mutations[rec.index];
                bump(metadata.replay_winner(target).await?);
                let slots = slots_of(mutation);
                if slots.file {
                    bump(metadata.replay_slot_winner(target, FILE_SLOT).await?);
                }
                if slots.inline {
                    bump(metadata.replay_slot_winner(target, INLINE_SLOT).await?);
                }
                if matches!(
                    mutation.mutation_type,
                    MutationType::Delete | MutationType::Purge
                ) {
                    bump(metadata.replay_slot_winner(target, DELETE_SLOT).await?);
                }
            }
        }
        Ok(floor)
    }
}
