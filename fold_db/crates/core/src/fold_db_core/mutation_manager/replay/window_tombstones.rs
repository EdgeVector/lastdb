//! Scoped snapshot delete and digest tombstone extraction for lowered-window recovery.

use super::snapshot_subslots::SnapshotScanCtx;
use super::MutationManager;
use crate::schema::types::field::FilterUtils;
use crate::schema::types::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget, DELETE_SLOT};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) const DIGEST_TOMBSTONE_PREFIX: &str = "digest:";

impl MutationManager {
    pub(super) async fn scan_schema_delete_tombstones(
        &self,
        schema_name: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), SchemaError> {
        let record_prefix = format!("{RECORD_PREFIX}{}:", record_space_uuid(schema_name));
        self.scan_applied_delete_addresses(&record_prefix, after, limit)
            .await
    }

    async fn scan_applied_delete_addresses(
        &self,
        record_prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), SchemaError> {
        let prefix = format!("{}:{record_prefix}", disk_format::kv::APPLIED_DELETE_FAMILY);
        let end = FilterUtils::create_prefix_end(&prefix)?;
        let start = after.map_or_else(|| prefix.clone(), |cursor| format!("{cursor}\0"));
        let rows = self
            .db_ops
            .read_scope()
            .await?
            .run_result(async {
                self.db_ops
                    .records()
                    .reader()
                    .scan_range_paged(start.as_bytes(), end.as_bytes(), limit)
                    .await
                    .map_err(SchemaError::from)
            })
            .await?;
        let has_more = rows.len() == limit;
        let next = if has_more {
            rows.last()
                .and_then(|(k, _)| std::str::from_utf8(k).ok().map(str::to_owned))
        } else {
            None
        };
        let addresses = rows
            .into_iter()
            .filter_map(|(raw_key, _)| {
                std::str::from_utf8(&raw_key)
                    .ok()
                    .and_then(|k| k.strip_prefix(disk_format::kv::APPLIED_DELETE_FAMILY))
                    .and_then(|s| s.strip_prefix(':'))
                    .filter(|s| s.starts_with(record_prefix))
                    .map(str::to_owned)
            })
            .collect();
        Ok((addresses, next))
    }

    pub(super) async fn collect_unlisted_snapshot_tombstones(
        &self,
        ctx: &SnapshotScanCtx<'_>,
        handled_known: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, ReplayStamp>, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let target_runtime = ctx.target_manager.db_ops.native_runtime();
        let schema_name = ctx.target.name.as_str();
        let target_space = record_space_uuid(schema_name);
        let target_prefix = format!("{RECORD_PREFIX}{target_space}:");
        let (snap_fence, snap_foreign, mut excluded_stamps) =
            transaction::scope(Arc::clone(&runtime), async {
                let meta = self.db_ops.metadata();
                Ok::<_, SchemaError>((
                    meta.replay_schema_fence(schema_name).await?,
                    meta.foreign_saved_replay_digests(&target_space).await?,
                    meta.all_schema_drop_and_fence_stamps().await?,
                ))
            })
            .await?;
        let (target_foreign, target_stamps) =
            transaction::scope(Arc::clone(&target_runtime), async {
                let meta = ctx.target_manager.db_ops.metadata();
                Ok::<_, SchemaError>((
                    meta.foreign_saved_replay_digests(&target_space).await?,
                    meta.all_schema_drop_and_fence_stamps().await?,
                ))
            })
            .await?;
        excluded_stamps.extend(target_stamps);
        let mut tombstones = BTreeMap::new();
        let mut seen_digests = handled_known.clone();
        seen_digests.extend(snap_foreign);
        seen_digests.extend(target_foreign);
        self.scan_snapshot_applied_deletes(
            ctx,
            &target_prefix,
            snap_fence.as_ref(),
            &mut seen_digests,
            &mut tombstones,
        )
        .await?;
        ctx.target_manager
            .collect_applied_delete_digests(&mut seen_digests)
            .await?;
        let digest_tombstones = transaction::scope(
            Arc::clone(&runtime),
            self.db_ops
                .metadata()
                .scan_record_delete_digests(ctx.bounds),
        )
        .await?;
        for (digest, d_stamp) in digest_tombstones {
            if seen_digests.contains(&digest)
                || &d_stamp <= ctx.bounds.0
                || ctx.bounds.1.is_some_and(|c| &d_stamp > c)
                || ctx.snap_drop == Some(&d_stamp)
                || snap_fence.as_ref().is_some_and(|sf| &d_stamp <= sf)
                || excluded_stamps.contains(&d_stamp)
            {
                continue;
            }
            tombstones.insert(format!("{DIGEST_TOMBSTONE_PREFIX}{digest}"), d_stamp);
        }
        Ok(tombstones)
    }

    async fn scan_snapshot_applied_deletes(
        &self,
        ctx: &SnapshotScanCtx<'_>,
        target_prefix: &str,
        snap_fence: Option<&ReplayStamp>,
        seen_digests: &mut BTreeSet<String>,
        tombstones: &mut BTreeMap<String, ReplayStamp>,
    ) -> Result<(), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let mut after: Option<String> = None;
        loop {
            let (addresses, next) = self
                .scan_applied_delete_addresses(RECORD_PREFIX, after.as_deref(), 128)
                .await?;
            for address in addresses {
                let newly_seen = seen_digests.insert(sha256_hex(&address));
                if !address.starts_with(target_prefix) || !newly_seen {
                    continue;
                }
                let del = transaction::scope(
                    Arc::clone(&runtime),
                    self.db_ops
                        .metadata()
                        .replay_slot_winner(ReplayTarget::Record(&address), DELETE_SLOT),
                )
                .await?;
                if let Some(d_stamp) = del.filter(|d| {
                    d > ctx.bounds.0
                        && ctx.bounds.1.is_none_or(|c| d <= c)
                        && ctx.snap_drop != Some(d)
                        && snap_fence.is_none_or(|sf| d > sf)
                }) {
                    tombstones.insert(address, d_stamp);
                }
            }
            let Some(cursor) = next else {
                break;
            };
            after = Some(cursor);
        }
        Ok(())
    }

    async fn collect_applied_delete_digests(
        &self,
        seen_digests: &mut BTreeSet<String>,
    ) -> Result<(), SchemaError> {
        let mut after: Option<String> = None;
        loop {
            let (addresses, next) = self
                .scan_applied_delete_addresses(RECORD_PREFIX, after.as_deref(), 128)
                .await?;
            for address in addresses {
                seen_digests.insert(sha256_hex(&address));
            }
            let Some(cursor) = next else {
                break;
            };
            after = Some(cursor);
        }
        Ok(())
    }
}
