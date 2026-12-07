//! Incompatible record scanning and atomic predecessor recovery during schema fence reconciliation.

use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Mutation, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{Metadata, ReplayStamp, ReplayTarget, DELETE_SLOT};
use lastdb_model::hex::sha256_hex;
use std::collections::BTreeMap;
use std::sync::Arc;

type RecoveredEntries = Vec<(ReplayStamp, Mutation)>;
type RecoveredMap = BTreeMap<String, RecoveredEntries>;

impl MutationManager {
    /// Canonical SHA-256 record-address digest when `mutation` is compatible with `schema`.
    #[must_use]
    pub fn replay_record_digest(&self, schema: &Schema, mutation: &Mutation) -> Option<String> {
        self.replay_compatible_address(schema, mutation)
            .map(|address| sha256_hex(&address))
    }

    /// Read-only scan returning SHA-256 record-address digests (mapped to their primary
    /// `KeyValue` when currently live) for all post-floor live records and deferred
    /// `SavedReplayFields` entries incompatible with `target` or carrying older post-floor
    /// attachment/creator subslots.
    pub async fn find_incompatible_replay_digests(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        target: &Schema,
    ) -> Result<BTreeMap<String, Option<KeyValue>>, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let Some(schema) = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?
        else {
            return Ok(BTreeMap::new());
        };
        let records = self.db_ops.records();
        let cmp = records.key_comparison_context(&schema)?;
        let ranged = schema.schema_type == DeclarativeSchemaType::HashRange;
        let mut cursor: Option<String> = None;
        let mut digests = BTreeMap::new();
        loop {
            let (pairs, next, has_more) = self
                .db_ops
                .read_scope()
                .await?
                .run_result(records.list_record_keys(&schema, &cmp, 64, cursor.as_deref(), None))
                .await?;
            if !pairs.is_empty() {
                let page = transaction::scope(Arc::clone(&runtime), async {
                    self.scan_incompatible_page(schema_name, &pairs, ranged, floor, target)
                        .await
                })
                .await?;
                for (digest, key) in page {
                    digests.insert(digest, Some(key));
                }
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        let saved =
            saved_fields::incompatible_saved_replay_digests(self, schema_name, floor, target)
                .await?;
        for digest in saved {
            digests.entry(digest).or_insert(None);
        }
        Ok(digests)
    }

    async fn scan_incompatible_page(
        &self,
        schema_name: &str,
        pairs: &[(String, String)],
        ranged: bool,
        floor: &ReplayStamp,
        target: &Schema,
    ) -> Result<Vec<(String, KeyValue)>, SchemaError> {
        let Some(live_schema) = self.resolve_replay_schema(schema_name).await? else {
            return Ok(Vec::new());
        };
        let metadata = self.db_ops.metadata();
        let mut out = Vec::new();
        for (hash, range) in pairs {
            let key = KeyValue::new(Some(hash.clone()), ranged.then(|| range.clone()));
            let Ok(address) = self.replay_record_address(&live_schema, &key) else {
                continue;
            };
            let Some(winner) = metadata
                .replay_winner(ReplayTarget::Record(&address))
                .await?
                .filter(|w| w > floor)
            else {
                continue;
            };
            let before = self.replay_preimage(&address).await?;
            if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                let digest = sha256_hex(&address);
                if !Self::is_live_record_compatible(target, live)
                    || metadata
                        .has_older_post_floor_subslot(&digest, floor, &winner)
                        .await?
                {
                    out.push((digest, key));
                }
            }
        }
        Ok(out)
    }

    /// Atomically prune and replay a single incompatible digest when every
    /// recovered entry is compatible with the currently installed schema.
    /// Returns `Ok(None)` if applied (or already compatible), or `Ok(Some(entries))`
    /// when a recovered entry requires `target` to be installed first.
    pub async fn recover_live_incompatible_digest(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        target: &Schema,
        entries: RecoveredEntries,
    ) -> Result<Option<RecoveredEntries>, SchemaError> {
        if entries.is_empty() {
            return Ok(None);
        }
        let runtime = self.db_ops.native_runtime();
        let metadata = self.db_ops.metadata();
        runtime
            .replay_accepted(transaction::scope(Arc::clone(&runtime), async move {
                let Some(live_schema) = self.resolve_replay_schema(schema_name).await? else {
                    return Ok(None);
                };
                if entries
                    .iter()
                    .any(|(_, m)| self.replay_compatible_address(&live_schema, m).is_none())
                {
                    return Ok(Some(entries));
                }
                let valid_entries: RecoveredEntries = entries
                    .into_iter()
                    .filter(|(_, m)| self.is_valid_recovered_candidate(&live_schema, m, None, None))
                    .collect();
                if !valid_entries.iter().any(|(_, m)| !m.replay_subslots_only) {
                    return Ok(None);
                }
                let key = valid_entries[0].1.key_value.clone();
                let Ok(address) = self.replay_record_address(&live_schema, &key) else {
                    return Ok(Some(valid_entries));
                };
                let Some(winner) = metadata
                    .replay_winner(ReplayTarget::Record(&address))
                    .await?
                    .filter(|w| w > floor)
                else {
                    return Ok(None);
                };
                let digest = sha256_hex(&address);
                let before = self.replay_preimage(&address).await?;
                if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                    if Self::is_live_record_compatible(target, live)
                        && !metadata
                            .has_older_post_floor_subslot(&digest, floor, &winner)
                            .await?
                    {
                        return Ok(None);
                    }
                    self.prune_incompatible_record(&live_schema, &address, key, floor)
                        .await?;
                } else if let Some(saved) = metadata.saved_replay_fields(&address).await? {
                    if Metadata::record_fields_compatible(target, &saved.fields)
                        && !metadata
                            .has_older_post_floor_subslot(&digest, floor, &winner)
                            .await?
                    {
                        return Ok(None);
                    }
                    let prior_delete = metadata
                        .replay_slot_winner(ReplayTarget::Record(&address), DELETE_SLOT)
                        .await?
                        .filter(|stamp| stamp > floor);
                    metadata
                        .reset_incompatible_record_replay(&address, prior_delete.as_ref())
                        .await?;
                } else {
                    return Ok(None);
                }
                for (rec_stamp, mutation) in valid_entries {
                    self.merge_recovered_record(&live_schema, &address, mutation, &rec_stamp)
                        .await?;
                }
                Ok::<_, SchemaError>(None)
            }))
            .await
    }

    /// Finish pruning and replaying deferred incompatible records inside the caller's
    /// active replay transaction after the pruned target schema has been installed.
    pub async fn finish_deferred_replay_recovery(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        deferred: &[String],
        recovered: &RecoveredMap,
    ) -> Result<(), SchemaError> {
        if deferred.is_empty() {
            return Ok(());
        }
        let Some(target) = self.resolve_replay_schema(schema_name).await? else {
            return Ok(());
        };
        let metadata = self.db_ops.metadata();
        for digest in deferred {
            let Some(entries) = recovered.get(digest).filter(|list| !list.is_empty()) else {
                continue;
            };
            let valid_entries: Vec<&(ReplayStamp, Mutation)> = entries
                .iter()
                .filter(|(_, m)| self.is_valid_recovered_candidate(&target, m, None, None))
                .collect();
            if !valid_entries.iter().any(|(_, m)| !m.replay_subslots_only) {
                continue;
            }
            let key = valid_entries[0].1.key_value.clone();
            let Ok(address) = self.replay_record_address(&target, &key) else {
                continue;
            };
            let before = self.replay_preimage(&address).await?;
            if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                let subslot_dirty = if let Some(w) = metadata
                    .replay_winner(ReplayTarget::Record(&address))
                    .await?
                    .filter(|w| w > floor)
                {
                    metadata
                        .has_older_post_floor_subslot(digest, floor, &w)
                        .await?
                } else {
                    false
                };
                if !Self::is_live_record_compatible(&target, live) || subslot_dirty {
                    self.prune_incompatible_record(&target, &address, key, floor)
                        .await?;
                }
            } else {
                let prior_delete = metadata
                    .replay_slot_winner(ReplayTarget::Record(&address), DELETE_SLOT)
                    .await?
                    .filter(|stamp| stamp > floor);
                metadata
                    .reset_incompatible_record_replay(&address, prior_delete.as_ref())
                    .await?;
            }
            for (rec_stamp, mutation) in valid_entries {
                let Some(rec_addr) = self.replay_compatible_address(&target, mutation) else {
                    continue;
                };
                self.merge_recovered_record(&target, &rec_addr, mutation.clone(), rec_stamp)
                    .await?;
            }
        }
        Ok(())
    }
}
