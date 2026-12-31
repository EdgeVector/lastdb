//! Read-only scanning and atomic replay for lowered schema conflict-floor windows.

use super::window_tombstones::DIGEST_TOMBSTONE_PREFIX;
use super::MutationManager;
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Mutation, SchemaError};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayStamp, ReplayTarget, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
};
use lastdb_model::hex::sha256_hex;
use std::collections::BTreeMap;
use std::sync::Arc;

type WindowScanTuple = (BTreeMap<String, KeyValue>, Vec<String>, Vec<String>);

impl MutationManager {
    /// Read-only scan of `(live_keys, live_synthetic_subslots, synthetic_tombstones)` in this
    /// store before lowering a conflict-derived `drop-winner`.
    pub async fn scan_lowered_window_state(
        &self,
        schema_name: &str,
        old_drop: &ReplayStamp,
    ) -> Result<WindowScanTuple, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        let (mut live_keys, mut live_synthetic) = (BTreeMap::new(), Vec::new());
        self.scan_live_window_state(schema_name, old_drop, &mut live_keys, &mut live_synthetic)
            .await?;
        let mut synthetic_tombstones = Vec::new();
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
                    synthetic_tombstones.push(address);
                }
            }
            let Some(cursor) = next else {
                break;
            };
            after = Some(cursor);
        }
        Ok((live_keys, live_synthetic, synthetic_tombstones))
    }

    async fn scan_live_window_state(
        &self,
        schema_name: &str,
        old_drop: &ReplayStamp,
        live_keys: &mut BTreeMap<String, KeyValue>,
        live_synthetic: &mut Vec<String>,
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
                    live_synthetic.push(address.clone());
                }
                live_keys.insert(sha256_hex(&address), key);
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        Ok(())
    }

    /// Recover skipped or floor-deleted records and snapshot tombstones in `(new_drop, old_drop]`
    /// inside the active replay transaction when an out-of-order operation lowers `drop-winner`.
    pub async fn apply_lowered_window_recovery(
        &self,
        schema_name: &str,
        (new_drop, old_drop): (&ReplayStamp, &ReplayStamp),
        records: &BTreeMap<String, Vec<(ReplayStamp, Mutation)>>,
        snapshot_tombstones: &BTreeMap<String, ReplayStamp>,
        (synthetic_tombstones, live_synthetic_subslots): (&[String], &[String]),
    ) -> Result<(), SchemaError> {
        if records.is_empty()
            && snapshot_tombstones.is_empty()
            && synthetic_tombstones.is_empty()
            && live_synthetic_subslots.is_empty()
        {
            return Ok(());
        }
        self.apply_window_tombstone_resets(
            old_drop,
            snapshot_tombstones,
            synthetic_tombstones,
            live_synthetic_subslots,
        )
        .await?;
        if records.is_empty() {
            return Ok(());
        }
        let Some(target) = self.resolve_replay_schema(schema_name).await? else {
            return Ok(());
        };
        let metadata = self.db_ops.metadata();
        for entries in records.values() {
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
        snapshot_tombstones: &BTreeMap<String, ReplayStamp>,
        synthetic_tombstones: &[String],
        live_synthetic_subslots: &[String],
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        for address in synthetic_tombstones {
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
                if metadata
                    .replay_winner(ReplayTarget::Record(address))
                    .await?
                    .is_some_and(|w| &w > old_drop)
                {
                    metadata
                        .clear_subslots_at_or_below(address, old_drop)
                        .await?;
                } else {
                    metadata
                        .reset_incompatible_record_replay(address, None)
                        .await?;
                }
            }
        }
        for address in live_synthetic_subslots {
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
        for (address_or_digest, d_stamp) in snapshot_tombstones {
            if let Some(digest) = address_or_digest.strip_prefix(DIGEST_TOMBSTONE_PREFIX) {
                metadata
                    .accept_replay_tombstone_by_digest(digest, d_stamp)
                    .await?;
            } else if self
                .replay_preimage(address_or_digest)
                .await?
                .as_deref()
                .is_none_or(|r| !r.is_live())
            {
                let rec = ReplayTarget::Record(address_or_digest);
                metadata.accept_replay(rec, d_stamp).await?;
                for slot in [FILE_SLOT, INLINE_SLOT, DELETE_SLOT] {
                    metadata.accept_replay_slot(rec, slot, d_stamp).await?;
                }
            }
        }
        Ok(())
    }
}
