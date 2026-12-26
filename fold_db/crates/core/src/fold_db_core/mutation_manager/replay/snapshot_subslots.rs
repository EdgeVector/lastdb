//! Subslot extraction helpers for [`super::snapshot_recover`], including compatible
//! attachment/creator carriers when a snapshot record's winning fields are incompatible.

use super::{saved_fields, MutationManager};
use crate::schema::types::{
    cas::CasExpectation, FileWrite, KeyValue, Mutation, MutationType, Schema,
};
use crate::schema::SchemaError;
use crate::storage::current_keys::families::record_file_path;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayCreation, ReplayStamp, ReplayTarget, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};
use lastdb_model::record_replacement::RecordTarget;
use lastdb_model::record_value::{FileMarker, InlineWrite, StoredRecord};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct SnapshotRecordMeta {
    pub(super) winner: Option<ReplayStamp>,
    pub(super) file: Option<ReplayStamp>,
    pub(super) inline: Option<ReplayStamp>,
    pub(super) delete: Option<ReplayStamp>,
    pub(super) creation: Option<ReplayCreation>,
}

pub(super) type SnapshotFiles = Vec<(String, FileMarker, ReplayStamp)>;

pub(super) struct SnapshotScanCtx<'a> {
    pub(super) deferred: Option<&'a mut SnapshotFiles>,
    pub(super) bounds: (&'a ReplayStamp, Option<&'a ReplayStamp>),
    pub(super) snap_drop: Option<&'a ReplayStamp>,
    pub(super) target: &'a Schema,
    pub(super) target_manager: &'a MutationManager,
}

fn snapshot_file_stamp(
    meta: &SnapshotRecordMeta,
    winner: &ReplayStamp,
    compatible: bool,
) -> Result<Option<ReplayStamp>, SchemaError> {
    if !compatible {
        return Ok(meta.file.clone().filter(|s| s != winner));
    }
    let file = meta.file.clone().unwrap_or_else(|| winner.clone());
    // An unsigned original still uses its previous fallback for ordering.
    // The signed repair supplies only the position used to open its bytes.
    if file.seq == 0 && file.time_ms == 0 && file.has_repair_source() {
        let source = file.file_source().map_err(SchemaError::InvalidData)?;
        let target = file.repair_target().map_err(SchemaError::InvalidData)?;
        return winner
            .with_repair_source(&source, target.as_ref())
            .map(Some)
            .map_err(SchemaError::InvalidData);
    }
    Ok(Some(file))
}

impl MutationManager {
    pub(super) async fn read_snapshot_record_meta(
        &self,
        address: &str,
    ) -> Result<(Option<Arc<StoredRecord>>, SnapshotRecordMeta), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        transaction::scope(Arc::clone(&runtime), async {
            let rec_target = ReplayTarget::Record(address);
            let live = self.replay_preimage(address).await?;
            let meta = SnapshotRecordMeta {
                winner: metadata.replay_winner(rec_target).await?,
                file: metadata.replay_slot_winner(rec_target, FILE_SLOT).await?,
                inline: metadata.replay_slot_winner(rec_target, INLINE_SLOT).await?,
                delete: metadata.replay_slot_winner(rec_target, DELETE_SLOT).await?,
                creation: metadata.replay_creation(address).await?,
            };
            Ok((live, meta))
        })
        .await
    }

    pub(super) async fn extract_one_snapshot_live(
        &self,
        ctx: &mut SnapshotScanCtx<'_>,
        address: &str,
        key: &KeyValue,
        include_delete: bool,
    ) -> Result<Vec<(ReplayStamp, Mutation)>, SchemaError> {
        let (before, meta) = self.read_snapshot_record_meta(address).await?;
        let mut by_stamp = BTreeMap::new();
        if include_delete {
            if let Some(d_stamp) = meta
                .delete
                .as_ref()
                .filter(|d| in_bounds(d, ctx.bounds) && ctx.snap_drop != Some(*d))
            {
                by_stamp.insert(
                    d_stamp.clone(),
                    saved_fields::as_mutation(&ctx.target.name, key.clone(), None),
                );
            }
        }
        let Some(live) = before.as_deref().filter(|r| r.is_live()) else {
            return Ok(by_stamp.into_iter().collect());
        };
        let fields_compatible = Self::is_live_record_compatible(ctx.target, live);
        let template = if fields_compatible {
            let mut tmpl =
                saved_fields::as_mutation(&ctx.target.name, key.clone(), Some(live.clone()));
            tmpl.copied_authorship = None;
            tmpl.writer = live.updated_by.clone();
            tmpl
        } else {
            subslot_only_template(
                ctx.target,
                key.clone(),
                &live.fields,
                live.updated_by.clone(),
            )
        };
        if ctx
            .target_manager
            .replay_compatible_address(ctx.target, &template)
            .is_none()
        {
            return Ok(by_stamp.into_iter().collect());
        }
        let w_stamp = meta.winner.clone().unwrap_or_else(|| fallback_stamp(live));
        if fields_compatible && in_bounds(&w_stamp, ctx.bounds) {
            by_stamp.insert(w_stamp.clone(), template.clone());
        }
        let f_stamp_opt = snapshot_file_stamp(&meta, &w_stamp, fields_compatible)?;
        if let Some(f_stamp) = f_stamp_opt.filter(|s| in_bounds(s, ctx.bounds)) {
            if let Some((fm, fw)) = self
                .extract_snapshot_file(address, live, &f_stamp, &meta, ctx)
                .await?
            {
                // BTreeMap keeps the old key on an equal insert. The fields
                // winner can have identical order without the file's repair binding.
                let mut entry = by_stamp
                    .remove(&f_stamp)
                    .unwrap_or_else(|| template.clone());
                entry.file = fm;
                entry.file_write = Some(fw);
                by_stamp.insert(f_stamp, entry);
            }
        }
        let i_stamp_opt = if fields_compatible {
            Some(meta.inline.clone().unwrap_or_else(|| w_stamp.clone()))
        } else {
            meta.inline.clone().filter(|s| s != &w_stamp)
        };
        if let Some(i_stamp) = i_stamp_opt.filter(|s| in_bounds(s, ctx.bounds)) {
            if let Some(iw) = self
                .extract_snapshot_inline(address, live, meta.inline.as_ref(), meta.delete.as_ref())
                .await?
            {
                let entry = by_stamp.entry(i_stamp).or_insert_with(|| template.clone());
                entry.inline_write = Some(iw);
            }
        }
        if let Some(created) = meta.creation.filter(|c| {
            (fields_compatible || c.stamp != w_stamp) && in_bounds(&c.stamp, ctx.bounds)
        }) {
            let entry = by_stamp
                .entry(created.stamp)
                .or_insert_with(|| template.clone());
            if created.created_by.is_some() {
                entry.writer = created.created_by;
            }
        }
        Ok(by_stamp.into_iter().collect())
    }

    async fn extract_snapshot_file(
        &self,
        address: &str,
        live: &StoredRecord,
        stamp: &ReplayStamp,
        meta: &SnapshotRecordMeta,
        ctx: &mut SnapshotScanCtx<'_>,
    ) -> Result<Option<(Option<FileMarker>, FileWrite)>, SchemaError> {
        if let Some(marker) = live.file.as_ref().filter(|m| m.missing) {
            return Ok(Some((Some(marker.clone()), FileWrite::Missing)));
        }
        if let Some((marker, ver)) = live.file.as_ref().zip(live.file_version.as_ref()) {
            let target_manager = ctx.target_manager;
            if let Some(selected) = ctx.deferred.as_deref_mut() {
                let path = record_file_path(address, ver)
                    .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
                let records = target_manager.db_ops.records();
                // A text edit advances the record stamp but leaves a pre-sync
                // file at its own, unsigned slot. Only use the record fallback
                // if the snapshot has no file slot. The caller must verify the
                // exact versioned path against this snapshot's attachment index.
                let source = stamp.file_source().map_err(SchemaError::InvalidData)?;
                let single_blob_ok = live.file_chunks.is_none()
                    && marker.size_bytes <= crate::storage::MAX_RECORD_FILE_BYTES;
                let write = if source.seq == 0
                    && meta
                        .file
                        .as_ref()
                        .map_or_else(|| *stamp == fallback_stamp(live), |slot| slot == stamp)
                    && marker.has_valid_hash()
                    && single_blob_ok
                {
                    records.format.defer_replay_file(marker, stamp)
                } else {
                    records.defer_replay_file(marker, &source)?
                };
                selected.push((path, marker.clone(), stamp.clone()));
                return Ok(Some((Some(marker.clone()), write)));
            }
            if let Some(map) = live.file_chunks.clone() {
                let write = self
                    .reissue_snapshot_chunks(address, ver, marker, map, target_manager)
                    .await?;
                return Ok(Some((Some(marker.clone()), write)));
            }
            let bytes = self
                .db_ops
                .read_scope()
                .await?
                .run_result(
                    self.db_ops
                        .records()
                        .format
                        .open_owned_record_file(address, ver, marker, None),
                )
                .await
                .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
            // A legacy snapshot has no external reference index.
            let plain = bytes.ok_or_else(|| {
                SchemaError::InvalidData(
                    "the recovery snapshot lacks a required attachment row".into(),
                )
            })?;
            let sealed = target_manager
                .db_ops
                .records()
                .seal_record_file(&plain, marker.name.clone(), marker.media_type.clone())
                .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
            return Ok(Some((Some(marker.clone()), sealed)));
        }
        if meta
            .file
            .as_ref()
            .is_some_and(|fs| meta.delete.as_ref() != Some(fs))
        {
            return Ok(Some((None, FileWrite::Clear)));
        }
        Ok(None)
    }

    /// Re-issue sealed CAS chunk rows from the source home into a FileWrite::Chunks.
    async fn reissue_snapshot_chunks(
        &self,
        address: &str,
        ver: &lastdb_model::portable_mutation::Position,
        marker: &FileMarker,
        map: lastdb_model::record_value::FileChunks,
        target_manager: &MutationManager,
    ) -> Result<FileWrite, SchemaError> {
        let path = record_file_path(address, ver)
            .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
        let rows = self
            .db_ops
            .read_scope()
            .await?
            .run_result(self.db_ops.records().format.read_chunked_rows(&path, &map))
            .await
            .map_err(|err| SchemaError::InvalidData(err.to_string()))?
            .ok_or_else(|| {
                SchemaError::InvalidData("the recovery snapshot lacks a required chunk row".into())
            })?;
        target_manager
            .db_ops
            .records()
            .install_chunked_rows(marker.clone(), map, rows)
            .map_err(|err| SchemaError::InvalidData(err.to_string()))
    }

    async fn extract_snapshot_inline(
        &self,
        address: &str,
        live: &StoredRecord,
        inline_stamp: Option<&ReplayStamp>,
        delete_stamp: Option<&ReplayStamp>,
    ) -> Result<Option<InlineWrite>, SchemaError> {
        if let Some(marker) = live.inline_file.as_ref() {
            let inline = self
                .db_ops
                .read_scope()
                .await?
                .run_result(
                    self.db_ops
                        .records()
                        .format
                        .open_inline_file(address, marker),
                )
                .await
                .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
            return Ok(inline.map(InlineWrite::Put));
        }
        if inline_stamp.is_some_and(|is| delete_stamp != Some(is)) {
            return Ok(Some(InlineWrite::Clear));
        }
        Ok(None)
    }
}

pub(super) fn subslot_only_template(
    target: &Schema,
    key: KeyValue,
    fields: &BTreeMap<String, Value>,
    writer: Option<String>,
) -> Mutation {
    let mut filtered = HashMap::new();
    for (name, val) in fields {
        if schema_types::DeclarativeSchemaDefinition::validate_field_name(name).is_err() {
            continue;
        }
        let mut single = HashMap::with_capacity(1);
        single.insert(name.clone(), val.clone());
        if super::super::replace::validate_fields(target, &single).is_ok() {
            filtered.insert(name.clone(), val.clone());
        }
    }
    let mut m = Mutation::with_uuid(
        Uuid::new_v4().to_string(),
        RecordTarget {
            schema: target.name.clone(),
            key,
        },
        filtered,
        MutationType::Replace,
        CasExpectation::Absent,
    );
    m.writer = writer;
    m.replay_subslots_only = true;
    m
}

pub(super) fn in_bounds(
    stamp: &ReplayStamp,
    (floor, ceiling): (&ReplayStamp, Option<&ReplayStamp>),
) -> bool {
    stamp > floor && ceiling.is_none_or(|c| stamp <= c)
}

fn fallback_stamp(live: &StoredRecord) -> ReplayStamp {
    ReplayStamp {
        time_ms: live.stamp.time_ms,
        signer: live.updated_by.clone().unwrap_or_default(),
        stream: "local".to_owned(),
        seq: 0,
        extra: disk_format::dto_store::UnknownMembers::new(),
    }
}
