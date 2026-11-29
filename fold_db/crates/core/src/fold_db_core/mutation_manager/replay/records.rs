//! The last-writer rule for one record entry of another device.
//!
//! A record has a winner row for its fields and attachment winner rows for its
//! external file and its inline file. Each part takes the value of its newest
//! write, independent of arrival order, and pre-drop entries at or below a
//! schema's `drop-winner` are ignored.

use super::saved_fields::{
    apply_attachment_patch, as_mutation, has_file, mutation_from_saved, saved_from_live,
    saved_from_mutation,
};
use super::{slots_of, MutationManager};
use crate::schema::types::{cas::CasExpectation, FileWrite, Mutation, MutationType, Schema};
use crate::schema::{SchemaError, SchemaState};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayCreation, ReplayStamp, ReplayTarget, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};

/// One entry of another device as the creator rule sees it.
struct MergedEntry<'a> {
    stamp: &'a ReplayStamp,
    deletes: bool,
    newest: bool,
    was_live: bool,
    creator: String,
}

/// The file and the inline file of a record: which of them a write sets or clears.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReplayAttachmentSlots {
    pub file: bool,
    pub inline: bool,
}

impl MutationManager {
    /// True when a remote record entry cannot change the fields or the parts named in `slots`.
    pub async fn is_replay_record_superseded(
        &self,
        mutation: &Mutation,
        stamp: &ReplayStamp,
        slots: ReplayAttachmentSlots,
    ) -> Result<bool, SchemaError> {
        self.schema_manager
            .ensure_unblocked(&mutation.schema_name)
            .await?;
        transaction::scope(self.db_ops.native_runtime(), async {
            let Some(schema_def) = self.resolve_replay_schema(&mutation.schema_name).await? else {
                return self.is_replay_schema_dropped(&mutation.schema_name).await;
            };
            let metadata = self.db_ops.metadata();
            if metadata
                .replay_drop_winner(&schema_def.name)
                .await?
                .is_some_and(|drop_stamp| stamp <= &drop_stamp)
            {
                return Ok(true);
            }
            let Some(address) = self.replay_compatible_address(&schema_def, mutation) else {
                return Ok(true);
            };
            let target = ReplayTarget::Record(&address);
            if metadata
                .replay_winner(target)
                .await?
                .is_none_or(|winner| &winner < stamp)
            {
                return Ok(false);
            }
            if slots.file && self.beats_slot(target, FILE_SLOT, stamp).await? {
                return Ok(false);
            }
            if slots.inline && self.beats_slot(target, INLINE_SLOT, stamp).await? {
                return Ok(false);
            }
            Ok(true)
        })
        .await
    }

    pub(super) async fn resolve_replay_schema(
        &self,
        schema_name: &str,
    ) -> Result<Option<Schema>, SchemaError> {
        let (schema, state) = self.schema_manager.get_schema_and_state(schema_name)?;
        if state == SchemaState::Blocked {
            return Ok(None);
        }
        if schema.is_some() {
            return Ok(schema);
        }
        if self.db_ops.schemas().get_schema_state(schema_name).await? == Some(SchemaState::Blocked)
        {
            return Ok(None);
        }
        self.db_ops.schemas().get_schema(schema_name).await
    }

    /// Apply the record write of an entry of another device, in the caller's replay scope.
    ///
    /// The writer of the record is `mutation.writer` when the caller sets it, and
    /// the signer of the entry (`stamp.writer_key`) otherwise. A member replica sets
    /// it to the proposer an owner entry incorporates, so `created_by` names the
    /// proposer as it does in the owner's store. A personal entry leaves it unset.
    pub async fn merge_replay_record(
        &self,
        mutation: Mutation,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        metadata.require_replay_scope()?;
        if metadata
            .replay_drop_winner(&mutation.schema_name)
            .await?
            .is_some_and(|drop_stamp| stamp <= &drop_stamp)
        {
            return Ok(());
        }
        let schema = self.load_schema_for_delta(&mutation.schema_name).await?;
        let Some(address) = self.replay_compatible_address(&schema, &mutation) else {
            tracing::warn!(
                target: "fold_node::database",
                schema = %schema.name,
                "skipping remote record mutation incompatible with the winning schema"
            );
            return Ok(());
        };
        self.merge_validated_record(&schema, &address, mutation, stamp)
            .await
    }

    pub(super) async fn merge_validated_record(
        &self,
        schema: &Schema,
        address: &str,
        mut mutation: Mutation,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        mutation.imported_written_at = Some(stamp.ordering_ms.saturating_mul(1_000_000));
        let target = ReplayTarget::Record(address);
        let slots = slots_of(&mutation);
        let deletes = matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        );
        let creator = mutation
            .writer
            .clone()
            .unwrap_or_else(|| stamp.writer_key.clone());
        let was_live = !deletes
            && self
                .replay_preimage(address)
                .await?
                .is_some_and(|record| record.is_live());
        let newest = metadata
            .replay_winner(target)
            .await?
            .is_none_or(|held| &held < stamp);
        let parts = if newest {
            self.apply_newest(schema, address, mutation, stamp).await?;
            metadata.accept_replay(target, stamp).await?;
            slots
        } else {
            let parts = ReplayAttachmentSlots {
                file: slots.file && self.beats_slot(target, FILE_SLOT, stamp).await?,
                inline: slots.inline && self.beats_slot(target, INLINE_SLOT, stamp).await?,
            };
            if parts.file || parts.inline {
                self.apply_older_parts(schema, address, mutation, stamp, parts)
                    .await?;
            }
            parts
        };
        if parts.file {
            metadata
                .accept_replay_slot(target, FILE_SLOT, stamp)
                .await?;
        }
        if parts.inline {
            metadata
                .accept_replay_slot(target, INLINE_SLOT, stamp)
                .await?;
        }
        let entry = MergedEntry {
            stamp,
            deletes,
            newest,
            was_live,
            creator,
        };
        self.track_creator(schema, address, entry).await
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
    async fn track_creator(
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
            if !held.is_some_and(|row| &row.stamp < stamp) {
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

    async fn beats_slot(
        &self,
        target: ReplayTarget<'_>,
        slot: &str,
        stamp: &ReplayStamp,
    ) -> Result<bool, SchemaError> {
        Ok(self
            .db_ops
            .metadata()
            .replay_slot_winner(target, slot)
            .await?
            .is_none_or(|held| stamp > &held))
    }

    async fn apply_newest(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let deletes = matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        );
        if schema.file_required {
            if deletes {
                metadata.stage_saved_replay_fields(address, None).await?;
                return self
                    .apply_replay_record(schema, mutation, &stamp.writer_key)
                    .await;
            }
            let before = self.replay_preimage(address).await?;
            let live = before.as_deref().filter(|record| record.is_live());
            if !has_file(&mutation, live) {
                let saved = saved_from_mutation(schema, &mutation, stamp, live)?;
                metadata
                    .stage_saved_replay_fields(address, Some(&saved))
                    .await?;
                let Some(live) = live else {
                    return Ok(());
                };
                let mut removal = as_mutation(&schema.name, live.key.clone(), None);
                removal.imported_written_at = mutation.imported_written_at;
                return self
                    .apply_replay_record(schema, removal, &stamp.writer_key)
                    .await;
            }
            metadata.stage_saved_replay_fields(address, None).await?;
        }
        self.apply_replay_record(schema, mutation, &stamp.writer_key)
            .await
    }

    async fn apply_older_parts(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
        stamp: &ReplayStamp,
        parts: ReplayAttachmentSlots,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let before = self.replay_preimage(address).await?;
        let deletes = matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        );
        let Some(live) = before.as_deref().filter(|record| record.is_live()) else {
            if schema.file_required && !deletes && parts.file && has_file(&mutation, None) {
                self.try_restore_saved_file(schema, address, mutation)
                    .await?;
            }
            return Ok(());
        };
        let clears = deletes
            || matches!(mutation.file_write, Some(FileWrite::Clear))
            || matches!(
                mutation.inline_write,
                Some(lastdb_model::record_value::InlineWrite::Clear)
            );
        if clears && live.file.is_none() && live.inline_file.is_none() {
            return Ok(());
        }
        let mut patched = as_mutation(&schema.name, live.key.clone(), Some(live.clone()));
        patched.imported_written_at = live.written_at();
        apply_attachment_patch(&mut patched, &mutation, deletes, parts);
        let writer = live
            .updated_by
            .as_deref()
            .or(mutation.writer.as_deref())
            .unwrap_or(&stamp.writer_key);
        if schema.file_required && !has_file(&patched, Some(live)) {
            let saved = saved_from_live(live, writer);
            metadata
                .stage_saved_replay_fields(address, Some(&saved))
                .await?;
            let mut removal = as_mutation(&schema.name, live.key.clone(), None);
            removal.imported_written_at = live.written_at();
            return self.apply_replay_record(schema, removal, writer).await;
        }
        self.apply_replay_record(schema, patched, writer).await
    }

    async fn try_restore_saved_file(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        if let Some(drop_stamp) = metadata.replay_drop_winner(&schema.name).await? {
            if metadata
                .replay_winner(ReplayTarget::Record(address))
                .await?
                .is_some_and(|winner| winner <= drop_stamp)
            {
                return metadata.stage_saved_replay_fields(address, None).await;
            }
        }
        let Some(saved) = metadata.saved_replay_fields(address).await? else {
            return Ok(());
        };
        let key = Self::canonical_primary_key(schema, &mutation.key_value)?;
        let mut restored = mutation_from_saved(&schema.name, key, &saved);
        restored.file = mutation.file;
        restored.file_write = mutation.file_write;
        if self.replay_compatible_address(schema, &restored).is_none() {
            return metadata.stage_saved_replay_fields(address, None).await;
        }
        let writer = saved.writer.clone();
        self.apply_replay_record(schema, restored, &writer).await?;
        metadata.stage_saved_replay_fields(address, None).await
    }

    fn replay_compatible_address(&self, schema: &Schema, mutation: &Mutation) -> Option<String> {
        let record_keys = schema.require_record_keys().ok()?;
        let key = Self::canonical_primary_key(schema, &mutation.key_value).ok()?;
        let address = self.db_ops.records().record_key(schema, &key).ok()?;
        if matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        ) {
            return Some(address);
        }
        let mut alternates = mutation.alternates.clone();
        Self::canonicalize_alternates(schema, &mut alternates).ok()?;
        let target = lastdb_model::record_replacement::RecordTarget {
            schema: schema.name.clone(),
            key,
            alternates,
        };
        target.validate(record_keys).ok()?;
        for field in mutation.record_fields.keys() {
            schema_types::DeclarativeSchemaDefinition::validate_field_name(field).ok()?;
        }
        crate::fold_db_core::mutation_manager::replace::validate_fields(
            schema,
            &mutation.record_fields,
        )
        .ok()?;
        Some(address)
    }

    /// Write one whole-record change in the caller's replay scope.
    async fn apply_replay_record(
        &self,
        schema: &Schema,
        mut mutation: Mutation,
        writer: &str,
    ) -> Result<(), SchemaError> {
        if mutation.writer.is_none() {
            mutation.writer = Some(writer.to_owned());
        }
        self.db_ops.metadata().require_replay_scope()?;
        let address = self.replay_record_address(schema, &mutation.key_value)?;
        let before = self.replay_preimage(&address).await?;
        let live = before.as_ref().filter(|record| record.is_live());
        match (&mutation.mutation_type, live) {
            (MutationType::Delete | MutationType::Purge, None) => return Ok(()),
            (MutationType::Delete | MutationType::Purge, Some(current)) => {
                mutation.alternates.clone_from(&current.alternates);
            }
            (_, Some(_)) => mutation.mutation_type = MutationType::Replace,
            (_, None) => mutation.mutation_type = MutationType::Create,
        }
        mutation.expected =
            live.map_or(CasExpectation::Absent, |current| CasExpectation::Revision {
                revision: current.stamp.revision(),
            });
        self.write_mutations_receipt(vec![mutation]).await?;
        Ok(())
    }
}
