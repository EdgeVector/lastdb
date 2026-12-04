//! The creator of a record: the writer of the first write since its last delete.
//!
//! The `created` row holds that write's stamp and writer, and the record's `created_by`
//! names the writer. Both are the same on every node whatever the order of arrival.

use super::saved_fields::as_mutation;
use super::MutationManager;
use crate::schema::types::Schema;
use crate::schema::SchemaError;
use crate::storage::format::metadata::{ReplayCreation, ReplayStamp, ReplayTarget, DELETE_SLOT};

/// One entry of another device as the creator rule sees it.
pub(super) struct MergedEntry<'a> {
    pub(super) stamp: &'a ReplayStamp,
    pub(super) deletes: bool,
    pub(super) newest: bool,
    pub(super) was_live: bool,
    pub(super) creator: String,
}

impl MutationManager {
    /// True when a non-delete remote entry could still lower the record's `created` row
    /// (and thus update `created_by`), even if its fields and attachments are superseded.
    pub(super) async fn could_lower_creator(
        &self,
        address: &str,
        mutation: &crate::schema::types::Mutation,
        stamp: &ReplayStamp,
    ) -> Result<bool, SchemaError> {
        if matches!(
            mutation.mutation_type,
            crate::schema::types::MutationType::Delete | crate::schema::types::MutationType::Purge
        ) {
            return Ok(false);
        }
        let metadata = self.db_ops.metadata();
        let target = ReplayTarget::Record(address);
        if metadata
            .replay_slot_winner(target, DELETE_SLOT)
            .await?
            .is_some_and(|floor| stamp <= &floor)
        {
            return Ok(false);
        }
        if let Some(row) = metadata.replay_creation(address).await? {
            return Ok(stamp < &row.stamp);
        }
        Ok(!self
            .replay_preimage(address)
            .await?
            .is_some_and(|record| record.is_live()))
    }

    /// Keep the `created` row on the first write of the record's live epoch, and the
    /// record's `created_by` on that write's writer, whatever the order of arrival.
    ///
    /// A write above the newest delete and below the held first write lowers the row.
    /// A delete ends the epoch when it is the newest write. A delete that arrives late,
    /// above the held first write but below the newest write, starts the epoch above it.
    /// The store keeps no writes but the newest, so the newest write stands as the first
    /// one then. That is the one case where nodes can differ: a node that applied a write
    /// between that delete and the newest write before the delete arrived names its writer.
    pub(super) async fn track_creator(
        &self,
        schema: &Schema,
        address: &str,
        entry: MergedEntry<'_>,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let target = ReplayTarget::Record(address);
        let stamp = entry.stamp;
        let held = metadata.replay_creation(address).await?;
        if entry.deletes {
            metadata
                .accept_replay_slot(target, DELETE_SLOT, stamp)
                .await?;
            if entry.newest {
                if held.is_some() {
                    metadata.stage_replay_creation(address, None).await?;
                }
                return Ok(());
            }
            if held.is_none_or(|row| &row.stamp >= stamp) {
                return Ok(());
            }
            let Some(winner) = metadata.replay_winner(target).await? else {
                return metadata.stage_replay_creation(address, None).await;
            };
            let live = self.replay_preimage(address).await?;
            let writer = match live.as_deref().filter(|record| record.is_live()) {
                Some(record) => record.updated_by.clone(),
                None => metadata
                    .saved_replay_fields(address)
                    .await?
                    .map(|saved| saved.writer),
            };
            let Some(writer) = writer else {
                return metadata.stage_replay_creation(address, None).await;
            };
            let row = ReplayCreation {
                stamp: winner,
                created_by: Some(writer),
            };
            metadata.stage_replay_creation(address, Some(&row)).await?;
            return self.settle_creator(schema, address, &row).await;
        }
        if metadata
            .replay_slot_winner(target, DELETE_SLOT)
            .await?
            .is_some_and(|floor| stamp <= &floor)
        {
            return Ok(());
        }
        let starts = match &held {
            // A live record with no row predates the row: its first write is unknown.
            None => !entry.was_live,
            Some(row) => stamp < &row.stamp,
        };
        if !starts {
            return Ok(());
        }
        let row = ReplayCreation {
            stamp: stamp.clone(),
            created_by: Some(entry.creator),
        };
        metadata.stage_replay_creation(address, Some(&row)).await?;
        self.settle_creator(schema, address, &row).await
    }

    /// Make the record, or the fields it holds while it awaits its file, name the
    /// writer of `row` as its creator. The fields, the files and `updated_by` stay.
    async fn settle_creator(
        &self,
        schema: &Schema,
        address: &str,
        row: &ReplayCreation,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let before = self.replay_preimage(address).await?;
        let Some(live) = before.as_deref().filter(|record| record.is_live()) else {
            if let Some(mut saved) = metadata.saved_replay_fields(address).await? {
                if saved.created_by != row.created_by {
                    saved.created_by.clone_from(&row.created_by);
                    metadata
                        .stage_saved_replay_fields(address, Some(&saved))
                        .await?;
                }
            }
            return Ok(());
        };
        if live.created_by == row.created_by {
            return Ok(());
        }
        let mut patched = as_mutation(&schema.name, live.key.clone(), Some(live.clone()));
        patched.imported_written_at = live.written_at();
        patched.copied_authorship = Some((row.created_by.clone(), live.updated_by.clone()));
        let writer = live
            .updated_by
            .clone()
            .unwrap_or_else(|| row.stamp.writer_key.clone());
        self.apply_replay_record(schema, patched, &writer).await
    }
}
