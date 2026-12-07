//! Read-only scanning and atomic replay for lowered schema conflict-floor windows
//! and unlisted snapshot delete tombstones.

use super::MutationManager;
use crate::schema::types::field::FilterUtils;
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Mutation, SchemaError};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayStamp, ReplayTarget, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Pre-commit read-only scan of live keys and synthetic `old_drop` stamps for lowered windows.
#[derive(Clone, Debug, Default)]
pub struct LoweredWindowScan {
    pub live_keys: BTreeMap<String, KeyValue>,
    pub live_synthetic_subslots: Vec<String>,
    pub synthetic_tombstones: Vec<String>,
}

/// Materialized records, snapshot tombstones, and synthetic `old_drop` resets for a lowered window.
#[derive(Clone, Debug, Default)]
pub struct LoweredWindowData {
    pub records: BTreeMap<String, Vec<(ReplayStamp, Mutation)>>,
    pub snapshot_tombstones: BTreeMap<String, ReplayStamp>,
    pub synthetic_tombstones: Vec<String>,
    pub live_synthetic_subslots: Vec<String>,
}

impl LoweredWindowData {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
            && self.snapshot_tombstones.is_empty()
            && self.synthetic_tombstones.is_empty()
            && self.live_synthetic_subslots.is_empty()
    }
}

impl MutationManager {
    pub(super) async fn scan_schema_delete_tombstones(
        &self,
        schema_name: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), SchemaError> {
        let prefix = format!(
            "{}:{RECORD_PREFIX}{}:",
            disk_format::kv::APPLIED_DELETE_FAMILY,
            record_space_uuid(schema_name)
        );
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
                    .and_then(|s| s.starts_with(RECORD_PREFIX).then(|| s.to_owned()))
            })
            .collect();
        Ok((addresses, next))
    }

    pub(super) async fn collect_unlisted_snapshot_tombstones(
        &self,
        schema_name: &str,
        bounds: (&ReplayStamp, Option<&ReplayStamp>),
        snap_drop: Option<&ReplayStamp>,
        filter_digests: Option<&BTreeSet<String>>,
        handled_known: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, ReplayStamp>, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let mut tombstones = BTreeMap::new();
        let mut after: Option<String> = None;
        loop {
            let (addresses, next) = self
                .scan_schema_delete_tombstones(schema_name, after.as_deref(), 128)
                .await?;
            for address in addresses {
                let digest = sha256_hex(&address);
                if handled_known.contains(&digest)
                    || filter_digests.is_some_and(|set| !set.contains(&digest))
                {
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
                    d > bounds.0 && bounds.1.is_none_or(|c| d <= c) && snap_drop != Some(d)
                }) {
                    tombstones.insert(address, d_stamp);
                }
            }
            let Some(cursor) = next else {
                break;
            };
            after = Some(cursor);
        }
        Ok(tombstones)
    }

    /// Read-only scan of live primary keys and synthetic `old_drop` stamps in this store
    /// before lowering a conflict-derived `drop-winner`.
    pub async fn scan_lowered_window_state(
        &self,
        schema_name: &str,
        old_drop: &ReplayStamp,
    ) -> Result<LoweredWindowScan, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        let mut scan = LoweredWindowScan::default();
        self.scan_live_window_state(schema_name, old_drop, &mut scan)
            .await?;
        let mut after: Option<String> = None;
        loop {
            let (addresses, next) = self
                .scan_schema_delete_tombstones(schema_name, after.as_deref(), 128)
                .await?;
            for address in addresses {
                let del = transaction::scope(
                    Arc::clone(&runtime),
                    metadata.replay_slot_winner(ReplayTarget::Record(&address), DELETE_SLOT),
                )
                .await?;
                if del.as_ref() == Some(old_drop) {
                    scan.synthetic_tombstones.push(address);
                }
            }
            let Some(cursor) = next else {
                break;
            };
            after = Some(cursor);
        }
        Ok(scan)
    }

    async fn scan_live_window_state(
        &self,
        schema_name: &str,
        old_drop: &ReplayStamp,
        scan: &mut LoweredWindowScan,
    ) -> Result<(), SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let Some(schema) = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?
        else {
            return Ok(());
        };
        let metadata = self.db_ops.metadata();
        let records = self.db_ops.records();
        let cmp = records.key_comparison_context(&schema)?;
        let ranged = schema.schema_type == DeclarativeSchemaType::HashRange;
        let mut cursor: Option<String> = None;
        loop {
            let (pairs, next, has_more) = self
                .db_ops
                .read_scope()
                .await?
                .run_result(records.list_record_keys(&schema, &cmp, 64, cursor.as_deref(), None))
                .await?;
            for (hash, range) in pairs {
                let key = KeyValue::new(Some(hash), ranged.then_some(range));
                let Ok(address) = self.replay_record_address(&schema, &key) else {
                    continue;
                };
                let has_synth = transaction::scope(Arc::clone(&runtime), async {
                    let rec = ReplayTarget::Record(&address);
                    for slot in [FILE_SLOT, INLINE_SLOT, DELETE_SLOT] {
                        if metadata.replay_slot_winner(rec, slot).await?.as_ref() == Some(old_drop)
                        {
                            return Ok::<_, SchemaError>(true);
                        }
                    }
                    Ok(false)
                })
                .await?;
                if has_synth {
                    scan.live_synthetic_subslots.push(address.clone());
                }
                scan.live_keys.insert(sha256_hex(&address), key);
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        Ok(())
    }

    /// Recover skipped or floor-deleted records and snapshot tombstones in `(new_drop, old_drop]`
    /// inside the active replay transaction when an out-of-order declaration lowers `drop-winner`.
    pub async fn apply_lowered_window_recovery(
        &self,
        schema_name: &str,
        new_drop: &ReplayStamp,
        old_drop: &ReplayStamp,
        data: &LoweredWindowData,
    ) -> Result<(), SchemaError> {
        if data.is_empty() {
            return Ok(());
        }
        self.apply_window_tombstone_resets(old_drop, data).await?;
        if data.records.is_empty() {
            return Ok(());
        }
        let Some(target) = self.resolve_replay_schema(schema_name).await? else {
            return Ok(());
        };
        let metadata = self.db_ops.metadata();
        for entries in data.records.values() {
            if entries.is_empty() {
                continue;
            }
            let key = entries[0].1.key_value.clone();
            let Ok(address) = self.replay_record_address(&target, &key) else {
                continue;
            };
            match metadata
                .replay_winner(ReplayTarget::Record(&address))
                .await?
            {
                Some(ref w) if w <= old_drop => {
                    self.prune_incompatible_record(&target, &address, key, new_drop)
                        .await?;
                }
                Some(_) => {
                    metadata
                        .clear_subslots_at_or_below(&address, old_drop)
                        .await?;
                }
                None => {}
            }
            for (rec_stamp, mutation) in entries {
                let Some(rec_addr) = self.replay_compatible_address(&target, mutation) else {
                    continue;
                };
                self.merge_recovered_record(&target, &rec_addr, mutation.clone(), rec_stamp)
                    .await?;
            }
        }
        Ok(())
    }

    async fn apply_window_tombstone_resets(
        &self,
        old_drop: &ReplayStamp,
        data: &LoweredWindowData,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        for address in &data.synthetic_tombstones {
            let non_live = self
                .replay_preimage(address)
                .await?
                .as_deref()
                .is_none_or(|r| !r.is_live());
            let is_synth = metadata
                .replay_slot_winner(ReplayTarget::Record(address), DELETE_SLOT)
                .await?
                .as_ref()
                == Some(old_drop);
            if non_live && is_synth {
                metadata
                    .reset_incompatible_record_replay(address, None)
                    .await?;
            }
        }
        for address in &data.live_synthetic_subslots {
            if metadata
                .replay_winner(ReplayTarget::Record(address))
                .await?
                .is_some_and(|w| &w > old_drop)
            {
                metadata
                    .clear_subslots_at_or_below(address, old_drop)
                    .await?;
            }
        }
        for (address, d_stamp) in &data.snapshot_tombstones {
            if self
                .replay_preimage(address)
                .await?
                .as_deref()
                .is_none_or(|r| !r.is_live())
            {
                let rec = ReplayTarget::Record(address);
                metadata.accept_replay(rec, d_stamp).await?;
                for slot in [FILE_SLOT, INLINE_SLOT, DELETE_SLOT] {
                    metadata.accept_replay_slot(rec, slot, d_stamp).await?;
                }
            }
        }
        Ok(())
    }
}
