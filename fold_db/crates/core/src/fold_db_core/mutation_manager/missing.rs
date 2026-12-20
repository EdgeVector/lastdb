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
    async fn file_position(&self, address: &str) -> Result<Option<ReplayStamp>, SchemaError> {
        Ok(self
            .db_ops
            .metadata()
            .replay_slot_winner(ReplayTarget::Record(address), FILE_SLOT)
            .await?
            .filter(|stamp| stamp.seq != 0))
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
            let at = self.file_position(&address).await?;
            if !row.is_live()
                || row.file.as_ref() != Some(&item.marker)
                || stamp_revision(&row.stamp) != item.revision
                || record_file_path(&address, version)? != item.path
                || !same(at.as_ref(), item.stamp.as_ref())
            {
                return Ok(None);
            }
            Ok::<_, SchemaError>(patch(schema_name, &row, at))
        })
        .await?;
        let Some(mut update) = update else {
            return Ok(false);
        };
        if let Some(write) = repair {
            let actual = match &write {
                FileWrite::Put(file) => file.marker(),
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
            update.missing_notice = false;
            update.missing_at = None;
            update.file = Some(expected);
            update.file_write = Some(write);
        }
        match self.write_record_batch(vec![update]).await {
            Ok(_) => Ok(true),
            Err(SchemaError::CasConflict { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn apply_missing_notice(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
    ) -> Result<(), SchemaError> {
        let Some(row) = self.replay_preimage(address).await? else {
            return Ok(());
        };
        let at = self.file_position(address).await?;
        if !row.is_live()
            || row.file.as_ref().is_some_and(|m| m.missing)
            || !matches!(mutation.file_write, Some(FileWrite::Missing))
            || !same(at.as_ref(), mutation.missing_at.as_ref())
        {
            return Ok(());
        }
        let Some(mut update) = patch(&schema.name, &row, at) else {
            return Ok(());
        };
        if update.file != mutation.file {
            return Ok(());
        }
        update.imported_written_at = row.written_at();
        self.write_record_batch(vec![update]).await?;
        Ok(())
    }
}
