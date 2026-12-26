//! A signed availability notice updates the file marker only. It never
//! recreates deleted records, replaces data or claims an unrelated edit.

use super::MutationManager;
use crate::schema::types::{CasExpectation, FileWrite, Mutation, MutationType, Schema};
use crate::schema::SchemaError;
use crate::storage::current_keys::families::record_file_path;
use crate::storage::disk_backup::accepted;
use crate::storage::disk_pack::snapshot::LiveFileRef;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget, FILE_SLOT};
use lastdb_model::record_replacement::RecordTarget;
use lastdb_model::record_value::{stamp_revision, StoredRecord};

fn patch(schema: &str, row: &StoredRecord, position: Option<ReplayStamp>) -> Option<Mutation> {
    let mut marker = row.file.clone()?;
    marker.missing = true;
    let mut update = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        RecordTarget {
            schema: schema.into(),
            key: row.key.clone(),
        },
        row.fields.clone().into_iter().collect(),
        MutationType::Replace,
        CasExpectation::Revision {
            revision: stamp_revision(&row.stamp),
        },
    );
    if let Some(meta) = row.meta.clone() {
        update.source_file_name = meta.source_file_name;
        update.metadata = Some(meta.metadata.into_iter().collect());
    }
    update.copied_authorship = Some((row.created_by.clone(), row.updated_by.clone()));
    // Availability changes must not restart the record's expiration clock.
    // The batch keeps this time for storage before assigning the signed entry
    // its own author time and sequence.
    update.imported_written_at = row.written_at();
    update.file_write = Some(FileWrite::Missing);
    update.missing_at =
        position.map(|at| ReplayStamp::new(at.time_ms, at.signer, at.stream, at.seq));
    update.missing_notice = true;
    update.file = Some(marker);
    Some(update)
}

// Ordering milliseconds can be clamped on replay. The signed coordinates
// identify the exact version independently of that local ordering choice.
fn same(at: Option<&ReplayStamp>, expected: Option<&ReplayStamp>) -> bool {
    match (at, expected) {
        (None, None) => true,
        (Some(a), Some(b)) => a.signer == b.signer && a.stream == b.stream && a.seq == b.seq,
        _ => false,
    }
}

impl MutationManager {
    async fn file_slot(&self, address: &str) -> Result<ReplayStamp, SchemaError> {
        Ok(self
            .db_ops
            .metadata()
            .replay_slot_winner(ReplayTarget::Record(address), FILE_SLOT)
            .await?
            .unwrap_or_else(|| ReplayStamp::new(0, String::new(), "local".into(), 0)))
    }

    /// Only the owner's snapshot path calls this. Absence produces a
    /// conditional notice. Repair requires a verified ordinary file write
    /// for precisely the marked content. In both cases the pinned revision
    /// is compared again inside the normal write transaction.
    pub async fn update_attachment_availability(
        &self,
        schema_name: &str,
        item: &LiveFileRef,
        repair: Option<FileWrite>,
    ) -> Result<bool, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        if !accepted::capture_enabled(&runtime) || !item.belongs_to(schema_name) {
            return Err(SchemaError::InvalidData(
                "missing notice needs an active signed log".into(),
            ));
        }
        let schema = self.schema_manager.require_schema_metadata(schema_name)?;
        let address = self.replay_record_address(&schema, &item.key)?;
        let update = transaction::scope(runtime, async {
            let Some(row) = self.replay_preimage(&address).await? else {
                return Ok(None);
            };
            let Some(version) = &row.file_version else {
                return Ok(None);
            };
            let slot = self.file_slot(&address).await?;
            let active = slot.file_source().map_err(SchemaError::InvalidData)?;
            let at = (active.seq != 0).then_some(active);
            if !row.is_live()
                || row.file.as_ref() != Some(&item.marker)
                || stamp_revision(&row.stamp) != item.revision
                || record_file_path(&address, version)? != item.path
                || !same(at.as_ref(), item.stamp.as_ref())
            {
                return Ok(None);
            }
            let target = if repair.is_some() {
                slot.repair_target().map_err(SchemaError::InvalidData)?
            } else {
                at
            };
            Ok::<_, SchemaError>(patch(schema_name, &row, target))
        })
        .await?;
        let Some(mut update) = update else {
            return Ok(false);
        };
        if let Some(write) = repair {
            let actual = match &write {
                FileWrite::Put(file) => file.marker(),
                FileWrite::Chunks(file) => file.marker(),
                FileWrite::LocalPath(file) => file.marker(),
                _ => {
                    return Err(SchemaError::InvalidData(
                        "repair requires the original file".into(),
                    ))
                }
            };
            let mut expected = item.marker.clone();
            expected.missing = false;
            if !item.marker.missing || actual != &expected {
                return Err(SchemaError::InvalidData(
                    "repair differs from missing file".into(),
                ));
            }
            // Keep the availability notice and its original target. This
            // is a new encryption position, not another user file edit.
            update.file = Some(expected);
            update.file_write = Some(write);
        }
        match self.write_record_batch(vec![update]).await {
            Ok(_) => Ok(true),
            Err(SchemaError::CasConflict { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Called inside the same transaction as the availability change. The
    /// old ordering coordinates continue to arbitrate edits and deletes.
    pub(super) async fn bind_repair(
        &self,
        address: &str,
        source: &ReplayStamp,
        previous: Option<&ReplayStamp>,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let target = ReplayTarget::Record(address);
        let slot = self.file_slot(address).await?;
        let slot = slot
            .with_repair_source(source, previous)
            .map_err(SchemaError::InvalidData)?;
        metadata
            .stage_replay_stamps([(target, Some(FILE_SLOT), &slot)])
            .await
    }

    // Use the same condition before looking up a remote upload and again
    // inside the replay transaction. Covered repairs may already be retired.
    pub(super) async fn repair_superseded(
        &self,
        address: &str,
        original: Option<&ReplayStamp>,
        stamp: &ReplayStamp,
    ) -> Result<bool, SchemaError> {
        let slot = self.file_slot(address).await?;
        let target = slot.repair_target().map_err(SchemaError::InvalidData)?;
        Ok(!same(target.as_ref(), original)
            || slot.has_repair_source()
                && stamp <= &slot.file_source().map_err(SchemaError::InvalidData)?)
    }

    pub(super) async fn apply_missing_notice(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let Some(row) = self.replay_preimage(address).await? else {
            return Ok(());
        };
        if !row.is_live() {
            return Ok(());
        }
        let repaired = match &mutation.file_write {
            Some(FileWrite::Missing) if !row.file.as_ref().is_some_and(|m| m.missing) => false,
            Some(FileWrite::Deferred(_) | FileWrite::Put(_) | FileWrite::Chunks(_)) => true,
            _ => return Ok(()),
        };
        let previous = mutation.missing_at.as_ref();
        if repaired {
            if self.repair_superseded(address, previous, stamp).await? {
                return Ok(());
            }
        } else {
            let active = self
                .file_slot(address)
                .await?
                .file_source()
                .map_err(SchemaError::InvalidData)?;
            if !same((active.seq != 0).then_some(&active), previous) {
                return Ok(());
            }
        }
        let Some(mut update) = patch(&schema.name, &row, previous.cloned()) else {
            return Ok(());
        };
        if repaired {
            // The repair can precede the notice on a different device
            // stream. Match the exact target even when still shown present.
            if let Some(marker) = update.file.as_mut() {
                marker.missing = false;
            }
            update.file_write = mutation.file_write;
        }
        if update.file != mutation.file {
            return Ok(());
        }
        self.write_record_batch(vec![update]).await?;
        if repaired {
            self.bind_repair(address, stamp, previous).await?;
        }
        Ok(())
    }
}
