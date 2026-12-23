//! Extract compatible post-floor replay record candidates from a temporary snapshot store.

use super::snapshot_subslots::{in_bounds, subslot_only_template, SnapshotFiles, SnapshotScanCtx};
use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Mutation, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    Metadata, ReplayStamp, ReplayTarget, DELETE_SLOT, INLINE_SLOT,
};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_value::InlineWrite;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type SnapshotEntries = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;
type SnapshotTombstones = BTreeMap<String, ReplayStamp>;

impl MutationManager {
    /// Read compatible replay entries and tombstones in `(floor, ceiling]` from this read-only
    /// snapshot store. A hosted caller supplies a list for the selected file
    /// references and must persist them before applying the recovered records.
    pub async fn extract_snapshot_replay_entries(
        &self,
        deferred: Option<&mut SnapshotFiles>,
        bounds: (&ReplayStamp, Option<&ReplayStamp>),
        target: &Schema,
        filter_digests: Option<&BTreeSet<String>>,
        known_keys: &BTreeMap<String, KeyValue>,
        target_manager: &Self,
    ) -> Result<(SnapshotEntries, SnapshotTombstones), SchemaError> {
        let schema_name = target.name.as_str();
        let runtime = self.db_ops.native_runtime();
        let snap_drop = transaction::scope(
            Arc::clone(&runtime),
            self.db_ops.metadata().replay_drop_winner(schema_name),
        )
        .await?;
        let mut ctx = SnapshotScanCtx {
            deferred,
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
        let snap_schema = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?;
        let tombstones = if filter_digests.is_none() && snap_schema.is_some() {
            self.collect_unlisted_snapshot_tombstones(&ctx, &handled_known)
                .await?
        } else {
            BTreeMap::new()
        };
        let Some(snap_schema) = snap_schema else {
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
                        &mut ctx,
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
                let fields_compat = Metadata::record_fields_compatible(ctx.target, &saved.fields);
                let (tmpl, saved_inline) = if fields_compat {
                    let mut m =
                        saved_fields::mutation_from_saved(&ctx.target.name, key.clone(), &saved);
                    m.copied_authorship = None;
                    let inline = m.inline_write.take();
                    (m, inline)
                } else {
                    let inline =
                        saved_fields::mutation_from_saved(&ctx.target.name, key.clone(), &saved)
                            .inline_write;
                    let m = subslot_only_template(
                        ctx.target,
                        key.clone(),
                        &saved.fields,
                        (!saved.writer.is_empty()).then(|| saved.writer.clone()),
                    );
                    (m, inline)
                };
                if fields_compat && in_bounds(&w_stamp, ctx.bounds) {
                    by_stamp.insert(w_stamp.clone(), tmpl.clone());
                }
                let i_stamp_opt = if fields_compat {
                    Some(inline_stamp.clone().unwrap_or_else(|| w_stamp.clone()))
                } else {
                    inline_stamp.clone().filter(|s| s != &w_stamp)
                };
                if let Some(i_stamp) = i_stamp_opt.filter(|s| in_bounds(s, ctx.bounds)) {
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
                if let Some(c) = creation.filter(|c| {
                    (fields_compat || c.stamp != w_stamp) && in_bounds(&c.stamp, ctx.bounds)
                }) {
                    let entry = by_stamp.entry(c.stamp).or_insert_with(|| tmpl.clone());
                    if c.created_by.is_some() {
                        entry.writer = c.created_by;
                    }
                }
            }
            if !by_stamp.is_empty() {
                out.entry(digest.clone()).or_default().extend(by_stamp);
            }
        }
        Ok(())
    }
}
