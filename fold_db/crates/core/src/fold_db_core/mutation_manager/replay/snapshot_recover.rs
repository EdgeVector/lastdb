//! Extract compatible post-floor replay record candidates from a temporary snapshot store.

use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{FileWrite, KeyValue, Mutation, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    Metadata, ReplayCreation, ReplayStamp, ReplayTarget, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_value::{FileMarker, InlineWrite, StoredRecord};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type SnapshotEntries = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;
type SnapshotTombstones = BTreeMap<String, ReplayStamp>;

struct SnapshotRecordMeta {
    winner: Option<ReplayStamp>,
    file: Option<ReplayStamp>,
    inline: Option<ReplayStamp>,
    delete: Option<ReplayStamp>,
    creation: Option<ReplayCreation>,
}

struct SnapshotScanCtx<'a> {
    bounds: (&'a ReplayStamp, Option<&'a ReplayStamp>),
    snap_drop: Option<&'a ReplayStamp>,
    target: &'a Schema,
    target_manager: &'a MutationManager,
}

impl MutationManager {
    /// Read compatible replay entries and tombstones in `(floor, ceiling]` from this read-only
    /// snapshot store, re-sealing any owned `disk-cas` attachment blobs for `target_manager`.
    pub async fn extract_snapshot_replay_entries(
        &self,
        schema_name: &str,
        bounds: (&ReplayStamp, Option<&ReplayStamp>),
        target: &Schema,
        filter_digests: Option<&BTreeSet<String>>,
        known_keys: &BTreeMap<String, KeyValue>,
        target_manager: &Self,
    ) -> Result<(SnapshotEntries, SnapshotTombstones), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let snap_drop = transaction::scope(
            Arc::clone(&runtime),
            self.db_ops.metadata().replay_drop_winner(schema_name),
        )
        .await?;
        let ctx = SnapshotScanCtx {
            bounds,
            snap_drop: snap_drop.as_ref(),
            target,
            target_manager,
        };
        let mut entries = SnapshotEntries::new();
        let mut handled_known = BTreeSet::new();
        self.extract_known_snapshot_rows(
            &ctx,
            filter_digests,
            known_keys,
            &mut entries,
            &mut handled_known,
        )
        .await?;
        let tombstones = self
            .collect_unlisted_snapshot_tombstones(
                schema_name,
                ctx.bounds,
                ctx.snap_drop,
                filter_digests,
                &handled_known,
            )
            .await?;
        let Some(snap_schema) = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?
        else {
            return Ok((entries, tombstones));
        };
        let records = self.db_ops.records();
        let cmp = records.key_comparison_context(&snap_schema)?;
        let ranged = snap_schema.schema_type == DeclarativeSchemaType::HashRange;
        let mut cursor: Option<String> = None;
        loop {
            let (pairs, next, has_more) = self
                .db_ops
                .read_scope()
                .await?
                .run_result(records.list_record_keys(
                    &snap_schema,
                    &cmp,
                    64,
                    cursor.as_deref(),
                    None,
                ))
                .await?;
            for (hash, range) in pairs {
                let key = KeyValue::new(Some(hash), ranged.then_some(range));
                let Ok(address) = self.replay_record_address(&snap_schema, &key) else {
                    continue;
                };
                let digest = sha256_hex(&address);
                if filter_digests.is_some_and(|set| !set.contains(&digest)) {
                    continue;
                }
                let row_entries = self
                    .extract_one_snapshot_live(
                        &ctx,
                        &address,
                        &key,
                        !handled_known.contains(&digest),
                    )
                    .await?;
                if !row_entries.is_empty() {
                    entries.entry(digest).or_default().extend(row_entries);
                }
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        Ok((entries, tombstones))
    }

    async fn extract_known_snapshot_rows(
        &self,
        ctx: &SnapshotScanCtx<'_>,
        filter_digests: Option<&BTreeSet<String>>,
        known_keys: &BTreeMap<String, KeyValue>,
        out: &mut SnapshotEntries,
        handled_known: &mut BTreeSet<String>,
    ) -> Result<(), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        for (digest, key) in known_keys {
            if filter_digests.is_some_and(|set| !set.contains(digest)) {
                continue;
            }
            let Ok(address) = ctx.target_manager.replay_record_address(ctx.target, key) else {
                continue;
            };
            handled_known.insert(digest.clone());
            let rec_target = ReplayTarget::Record(&address);
            let (delete, saved_opt) = transaction::scope(Arc::clone(&runtime), async {
                let del = metadata.replay_slot_winner(rec_target, DELETE_SLOT).await?;
                let Some(saved) = metadata.saved_replay_fields(&address).await? else {
                    return Ok::<_, SchemaError>((del, None));
                };
                let winner = metadata.replay_winner(rec_target).await?;
                let inline = metadata.replay_slot_winner(rec_target, INLINE_SLOT).await?;
                let creation = metadata.replay_creation(&address).await?;
                Ok((del, winner.map(|w| (saved, w, inline, creation))))
            })
            .await?;
            let mut by_stamp = BTreeMap::new();
            if let Some(d_stamp) = delete
                .as_ref()
                .filter(|d| in_bounds(d, ctx.bounds) && ctx.snap_drop != Some(*d))
            {
                let del = saved_fields::as_mutation(&ctx.target.name, key.clone(), None);
                by_stamp.insert(d_stamp.clone(), del);
            }
            if let Some((saved, w_stamp, inline_stamp, creation)) = saved_opt {
                if Metadata::record_fields_compatible(ctx.target, &saved.fields) {
                    let mut tmpl =
                        saved_fields::mutation_from_saved(&ctx.target.name, key.clone(), &saved);
                    tmpl.copied_authorship = None;
                    let saved_inline = tmpl.inline_write.take();
                    if in_bounds(&w_stamp, ctx.bounds) {
                        by_stamp.insert(w_stamp.clone(), tmpl.clone());
                    }
                    let i_stamp = inline_stamp.clone().unwrap_or_else(|| w_stamp.clone());
                    if in_bounds(&i_stamp, ctx.bounds) {
                        let iw = if saved_inline.is_some() {
                            saved_inline
                        } else if inline_stamp
                            .as_ref()
                            .is_some_and(|is| delete.as_ref() != Some(is))
                        {
                            Some(InlineWrite::Clear)
                        } else {
                            None
                        };
                        if let Some(write) = iw {
                            by_stamp
                                .entry(i_stamp)
                                .or_insert_with(|| tmpl.clone())
                                .inline_write = Some(write);
                        }
                    }
                    if let Some(c) = creation.filter(|c| in_bounds(&c.stamp, ctx.bounds)) {
                        let entry = by_stamp.entry(c.stamp).or_insert_with(|| tmpl.clone());
                        if c.created_by.is_some() {
                            entry.writer = c.created_by;
                        }
                    }
                }
            }
            if !by_stamp.is_empty() {
                out.entry(digest.clone()).or_default().extend(by_stamp);
            }
        }
        Ok(())
    }

    async fn read_snapshot_record_meta(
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

    async fn extract_one_snapshot_live(
        &self,
        ctx: &SnapshotScanCtx<'_>,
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
        if !Self::is_live_record_compatible(ctx.target, live) {
            return Ok(by_stamp.into_iter().collect());
        }
        let mut template =
            saved_fields::as_mutation(&ctx.target.name, key.clone(), Some(live.clone()));
        template.copied_authorship = None;
        template.writer = live.updated_by.clone();
        if ctx
            .target_manager
            .replay_compatible_address(ctx.target, &template)
            .is_none()
        {
            return Ok(by_stamp.into_iter().collect());
        }
        let w_stamp = meta.winner.unwrap_or_else(|| fallback_stamp(live));
        if in_bounds(&w_stamp, ctx.bounds) {
            by_stamp.insert(w_stamp.clone(), template.clone());
        }
        let f_stamp = meta.file.clone().unwrap_or_else(|| w_stamp.clone());
        if in_bounds(&f_stamp, ctx.bounds) {
            if let Some((fm, fw)) = self
                .extract_snapshot_file(
                    address,
                    live,
                    meta.file.as_ref(),
                    meta.delete.as_ref(),
                    ctx.target_manager,
                )
                .await?
            {
                let entry = by_stamp.entry(f_stamp).or_insert_with(|| template.clone());
                entry.file = fm;
                entry.file_write = Some(fw);
            }
        }
        let i_stamp = meta.inline.clone().unwrap_or_else(|| w_stamp.clone());
        if in_bounds(&i_stamp, ctx.bounds) {
            if let Some(iw) = self
                .extract_snapshot_inline(address, live, meta.inline.as_ref(), meta.delete.as_ref())
                .await?
            {
                let entry = by_stamp.entry(i_stamp).or_insert_with(|| template.clone());
                entry.inline_write = Some(iw);
            }
        }
        if let Some(created) = meta.creation.filter(|c| in_bounds(&c.stamp, ctx.bounds)) {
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
        file_stamp: Option<&ReplayStamp>,
        delete_stamp: Option<&ReplayStamp>,
        target_manager: &Self,
    ) -> Result<Option<(Option<FileMarker>, FileWrite)>, SchemaError> {
        if let Some((marker, ver)) = live.file.as_ref().zip(live.file_version.as_ref()) {
            let bytes = self
                .db_ops
                .read_scope()
                .await?
                .run_result(
                    self.db_ops
                        .records()
                        .format
                        .open_owned_record_file(address, ver, marker),
                )
                .await
                .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
            let Some(plain) = bytes else {
                return Ok(None);
            };
            let sealed = target_manager
                .db_ops
                .records()
                .seal_record_file(&plain, marker.name.clone(), marker.media_type.clone())
                .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
            return Ok(Some((Some(marker.clone()), sealed)));
        }
        if file_stamp.is_some_and(|fs| delete_stamp != Some(fs)) {
            return Ok(Some((None, FileWrite::Clear)));
        }
        Ok(None)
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

fn in_bounds(stamp: &ReplayStamp, (floor, ceiling): (&ReplayStamp, Option<&ReplayStamp>)) -> bool {
    stamp > floor && ceiling.is_none_or(|c| stamp <= c)
}

fn fallback_stamp(live: &StoredRecord) -> ReplayStamp {
    ReplayStamp {
        ordering_ms: live.stamp.authored_at_ms,
        writer_key: live.updated_by.clone().unwrap_or_default(),
        writer_device: "local".to_owned(),
        writer_seq: 0,
    }
}
