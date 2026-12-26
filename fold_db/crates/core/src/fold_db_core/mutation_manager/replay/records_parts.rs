//! Older-part attachment patching, saved-fields file restoration, and whole-record replay commits.

use super::records::ReplayAttachmentSlots;
use super::saved_fields::{
    apply_attachment_patch, as_mutation, has_file, mutation_from_saved, patch_saved_inline,
    resolve_saved_inline, saved_from_live,
};
use super::MutationManager;
use crate::schema::types::{cas::CasExpectation, FileWrite, Mutation, MutationType, Schema};
use crate::schema::SchemaError;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget};

impl MutationManager {
    pub(super) async fn apply_older_parts(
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
                self.try_restore_saved_file(schema, address, mutation, parts)
                    .await?;
            } else if schema.file_required && parts.inline {
                patch_saved_inline(self, address, &mutation, deletes).await?;
            }
            return Ok(());
        };
        let puts_file = !deletes
            && parts.file
            && matches!(
                mutation.file_write,
                Some(
                    FileWrite::Put(_)
                        | FileWrite::Chunks(_)
                        | FileWrite::LocalPath(_)
                        | FileWrite::Deferred(_)
                        | FileWrite::Missing
                )
            );
        let puts_inline = !deletes
            && parts.inline
            && matches!(
                mutation.inline_write,
                Some(lastdb_model::record_value::InlineWrite::Put(_))
            );
        if !puts_file && !puts_inline && live.file.is_none() && live.inline_file.is_none() {
            return Ok(());
        }
        let mut patched = as_mutation(&schema.name, live.key.clone(), Some(live.clone()));
        patched.imported_written_at = live.written_at();
        apply_attachment_patch(&mut patched, &mutation, deletes, parts);
        let writer = live
            .updated_by
            .as_deref()
            .or(mutation.writer.as_deref())
            .unwrap_or(&stamp.signer);
        if schema.file_required && !has_file(&patched, Some(live)) {
            let inline =
                resolve_saved_inline(self, address, patched.inline_write.as_ref(), Some(live))
                    .await?;
            let saved = saved_from_live(live, writer, inline);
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
        parts: ReplayAttachmentSlots,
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
        if parts.inline {
            restored.inline_write = mutation.inline_write;
        }
        if self.replay_compatible_address(schema, &restored).is_none() {
            return metadata.stage_saved_replay_fields(address, None).await;
        }
        let writer = saved.writer.clone();
        self.apply_replay_record(schema, restored, &writer).await?;
        metadata.stage_saved_replay_fields(address, None).await
    }

    pub(super) fn replay_compatible_address(
        &self,
        schema: &Schema,
        mutation: &Mutation,
    ) -> Option<String> {
        let record_keys = schema.require_record_keys().ok()?;
        let key = Self::canonical_primary_key(schema, &mutation.key_value).ok()?;
        let address = self.db_ops.records().record_key(schema, &key).ok()?;
        if matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        ) {
            return Some(address);
        }
        let target = lastdb_model::record_replacement::RecordTarget {
            schema: schema.name.clone(),
            key,
        };
        target.validate(record_keys).ok()?;
        for field in mutation.record_fields.keys() {
            schema_types::DeclarativeSchemaDefinition::validate_field_name(field).ok()?;
        }
        super::super::replace::validate_fields(schema, &mutation.record_fields).ok()?;
        Some(address)
    }

    /// Write one whole-record change in the caller's replay scope.
    pub(super) async fn apply_replay_record(
        &self,
        schema: &Schema,
        mut mutation: Mutation,
        writer: &str,
    ) -> Result<(), SchemaError> {
        if mutation.writer.is_none() && !writer.is_empty() {
            mutation.writer = Some(writer.to_owned());
        }
        self.db_ops.metadata().require_replay_scope()?;
        let address = self.replay_record_address(schema, &mutation.key_value)?;
        let before = self.replay_preimage(&address).await?;
        let live = before.as_ref().filter(|record| record.is_live());
        match (&mutation.mutation_type, live) {
            (MutationType::Delete | MutationType::Purge, None) => return Ok(()),
            (MutationType::Delete | MutationType::Purge, Some(_)) => {}
            (_, Some(_)) => mutation.mutation_type = MutationType::Replace,
            (_, None) => mutation.mutation_type = MutationType::Create,
        }
        mutation.expected =
            live.map_or(CasExpectation::Absent, |current| CasExpectation::Revision {
                revision: lastdb_model::record_value::stamp_revision(&current.stamp),
            });
        self.write_record_batch(vec![mutation]).await?;
        Ok(())
    }
}
