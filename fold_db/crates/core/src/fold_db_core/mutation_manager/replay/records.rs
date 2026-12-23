//! The last-writer rule for one record entry of another device.
//!
//! A record has a winner row for its fields and attachment winner rows for its
//! external file and its inline file. Each part takes the value of its newest
//! write, independent of arrival order, and pre-drop entries at or below a
//! schema's `drop-winner` are ignored.

use super::creator::MergedEntry;
use super::saved_fields::{as_mutation, has_file, resolve_saved_inline, saved_from_mutation};
use super::{slots_of, MutationManager};
use crate::schema::types::{FileWrite, Mutation, MutationType, Schema};
use crate::schema::{SchemaError, SchemaState};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget, FILE_SLOT, INLINE_SLOT};

/// The file and the inline file of a record: which of them a write sets or clears.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReplayAttachmentSlots {
    pub file: bool,
    pub inline: bool,
}

impl MutationManager {
    /// True when a remote record entry cannot change the fields, the parts named in `slots`,
    /// or the record's creator.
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
                return self
                    .is_replay_schema_dropped_at(&mutation.schema_name, stamp, false)
                    .await;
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
            if mutation.missing_notice {
                return self
                    .repair_superseded(&address, mutation.missing_at.as_ref(), stamp)
                    .await;
            }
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
            if self.could_lower_creator(&address, mutation, stamp).await? {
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
    /// the signer of the entry (`stamp.signer`) otherwise. A member replica sets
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
        if let Some(write @ FileWrite::Deferred(file)) = &mutation.file_write {
            if !self.db_ops.records().format.admits_deferred(write)
                || !file.matches_position(&stamp.file_source().map_err(SchemaError::InvalidData)?)
                || mutation.file.as_ref() != Some(file.marker())
                || matches!(
                    mutation.mutation_type,
                    MutationType::Delete | MutationType::Purge
                )
            {
                return Err(SchemaError::InvalidData(
                    "deferred attachment does not match its replay entry".into(),
                ));
            }
        }
        if mutation.missing_notice {
            return self
                .apply_missing_notice(schema, address, mutation, stamp)
                .await;
        }
        let file_stamp = stamp;
        let ordinary = stamp
            .has_repair_source()
            .then(|| stamp.without_repair_source());
        let stamp = ordinary.as_ref().unwrap_or(stamp);
        mutation.imported_written_at = Some(stamp.time_ms.saturating_mul(1_000_000));
        let target = ReplayTarget::Record(address);
        let slots = slots_of(&mutation);
        let deletes = matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        );
        let creator = mutation
            .writer
            .clone()
            .unwrap_or_else(|| stamp.signer.clone());
        let preimage = self.replay_preimage(address).await?;
        let is_live = preimage
            .as_deref()
            .is_some_and(lastdb_model::record_value::StoredRecord::is_live);
        let held_winner = metadata.replay_winner(target).await?;
        if mutation.replay_subslots_only {
            let has_saved = !is_live
                && schema.file_required
                && metadata.saved_replay_fields(address).await?.is_some();
            if held_winner.is_none() || (!is_live && !has_saved) {
                return Ok(());
            }
        }
        let was_live = !deletes && is_live;
        let newest = !mutation.replay_subslots_only && held_winner.is_none_or(|held| &held < stamp);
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
                .accept_replay_slot(target, FILE_SLOT, file_stamp)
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

    pub(super) async fn beats_slot(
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
                    .apply_replay_record(schema, mutation, &stamp.signer)
                    .await;
            }
            let before = self.replay_preimage(address).await?;
            let live = before.as_deref().filter(|record| record.is_live());
            if !has_file(&mutation, live) {
                let inline =
                    resolve_saved_inline(self, address, mutation.inline_write.as_ref(), live)
                        .await?;
                let saved = saved_from_mutation(schema, &mutation, stamp, live, inline)?;
                metadata
                    .stage_saved_replay_fields(address, Some(&saved))
                    .await?;
                let Some(live) = live else {
                    return Ok(());
                };
                let mut removal = as_mutation(&schema.name, live.key.clone(), None);
                removal.imported_written_at = mutation.imported_written_at;
                return self
                    .apply_replay_record(schema, removal, &stamp.signer)
                    .await;
            }
            metadata.stage_saved_replay_fields(address, None).await?;
        }
        self.apply_replay_record(schema, mutation, &stamp.signer)
            .await
    }
}
