//! Schema floor and target-compatibility reconciliation for stored replay records and attachments.

use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Mutation, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{Metadata, ReplayStamp, ReplayTarget, DELETE_SLOT};
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_replacement::RecordTarget;
use lastdb_model::record_value::StoredRecord;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type RecoveredMap = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;

impl MutationManager {
    /// Canonical SHA-256 record-address digest when `mutation` is compatible with `schema`.
    #[must_use]
    pub fn replay_record_digest(&self, schema: &Schema, mutation: &Mutation) -> Option<String> {
        self.replay_compatible_address(schema, mutation)
            .map(|address| sha256_hex(&address))
    }

    /// Read-only scan returning SHA-256 record-address digests for all post-floor
    /// live records and deferred `SavedReplayFields` entries incompatible with `target`.
    pub async fn find_incompatible_replay_digests(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        target: &Schema,
    ) -> Result<BTreeSet<String>, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let Some(schema) = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?
        else {
            return Ok(BTreeSet::new());
        };
        let records = self.db_ops.records();
        let cmp = records.key_comparison_context(&schema)?;
        let ranged = schema.schema_type == DeclarativeSchemaType::HashRange;
        let mut cursor: Option<String> = None;
        let mut digests = BTreeSet::new();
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
                digests.extend(page);
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        let saved =
            saved_fields::incompatible_saved_replay_digests(self, schema_name, floor, target)
                .await?;
        digests.extend(saved);
        Ok(digests)
    }

    async fn scan_incompatible_page(
        &self,
        schema_name: &str,
        pairs: &[(String, String)],
        ranged: bool,
        floor: &ReplayStamp,
        target: &Schema,
    ) -> Result<Vec<String>, SchemaError> {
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
            let above_floor = metadata
                .replay_winner(ReplayTarget::Record(&address))
                .await?
                .is_some_and(|w| &w > floor);
            if !above_floor {
                continue;
            }
            let before = self.replay_preimage(&address).await?;
            if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                if !Self::is_live_record_compatible(target, live) {
                    out.push(sha256_hex(&address));
                }
            }
        }
        Ok(out)
    }

    /// Reconcile stored records of `schema_name` against a raised `drop-winner` floor
    /// in bounded transactions, removing records and attachments at or below `floor`,
    /// pruning post-floor records incompatible with `target`, and atomically recovering
    /// any compatible predecessors supplied in `recovered`. Returns record-address digests
    /// deferred until `target` is installed (when a recovered entry requires a field type
    /// that changed between the live schema and `target`).
    pub async fn reconcile_replay_schema_floor(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        target: Option<&Schema>,
        recovered: &RecoveredMap,
    ) -> Result<Vec<String>, SchemaError> {
        let runtime = self.db_ops.native_runtime();
        let Some(schema) = transaction::scope(
            Arc::clone(&runtime),
            self.resolve_replay_schema(schema_name),
        )
        .await?
        else {
            return Ok(Vec::new());
        };
        let records = self.db_ops.records();
        let cmp = records.key_comparison_context(&schema)?;
        let ranged = schema.schema_type == DeclarativeSchemaType::HashRange;
        let mut cursor: Option<String> = None;
        let mut replayed = BTreeSet::new();
        let mut deferred = Vec::new();
        loop {
            let (pairs, next, has_more) = self
                .db_ops
                .read_scope()
                .await?
                .run_result(records.list_record_keys(&schema, &cmp, 64, cursor.as_deref(), None))
                .await?;
            if !pairs.is_empty() {
                let (page_replayed, page_deferred) = runtime
                    .replay_accepted(transaction::scope(Arc::clone(&runtime), async {
                        let Some(live_schema) = self.resolve_replay_schema(schema_name).await?
                        else {
                            return Ok((Vec::new(), Vec::new()));
                        };
                        let mut done = Vec::new();
                        let mut defer = Vec::new();
                        for (hash, range) in &pairs {
                            let key =
                                KeyValue::new(Some(hash.clone()), ranged.then(|| range.clone()));
                            let Ok(address) = self.replay_record_address(&live_schema, &key) else {
                                continue;
                            };
                            match self
                                .reconcile_one_record(
                                    &live_schema,
                                    &address,
                                    key,
                                    floor,
                                    target,
                                    recovered,
                                )
                                .await?
                            {
                                RecordAction::Normal => {}
                                RecordAction::Pruned(digest) => done.push(digest),
                                RecordAction::Deferred(digest) => defer.push(digest),
                            }
                        }
                        Ok::<_, SchemaError>((done, defer))
                    }))
                    .await?;
                replayed.extend(page_replayed);
                deferred.extend(page_deferred);
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        let saved_cleared =
            saved_fields::reconcile_saved_replay_floor(self, schema_name, floor, target).await?;
        let saved_deferred = self
            .replay_saved_recovered(schema_name, &saved_cleared, &replayed, recovered)
            .await?;
        deferred.extend(saved_deferred);
        Ok(deferred)
    }

    async fn replay_saved_recovered(
        &self,
        schema_name: &str,
        saved_cleared: &[String],
        replayed: &BTreeSet<String>,
        recovered: &RecoveredMap,
    ) -> Result<Vec<String>, SchemaError> {
        let pending: Vec<&String> = saved_cleared
            .iter()
            .filter(|digest| !replayed.contains(*digest) && recovered.contains_key(*digest))
            .collect();
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let runtime = self.db_ops.native_runtime();
        let mut deferred = Vec::new();
        for chunk in pending.chunks(32) {
            let chunk_deferred = runtime
                .replay_accepted(transaction::scope(Arc::clone(&runtime), async {
                    let Some(live_schema) = self.resolve_replay_schema(schema_name).await? else {
                        return Ok(Vec::new());
                    };
                    let mut defer = Vec::new();
                    for &digest in chunk {
                        let Some(entries) = recovered.get(digest) else {
                            continue;
                        };
                        let live_ok = entries.iter().all(|(_, m)| {
                            self.replay_compatible_address(&live_schema, m).is_some()
                        });
                        if !live_ok {
                            defer.push(digest.clone());
                            continue;
                        }
                        for (rec_stamp, mutation) in entries {
                            let Some(address) =
                                self.replay_compatible_address(&live_schema, mutation)
                            else {
                                continue;
                            };
                            self.merge_validated_record(
                                &live_schema,
                                &address,
                                mutation.clone(),
                                rec_stamp,
                            )
                            .await?;
                        }
                    }
                    Ok::<_, SchemaError>(defer)
                }))
                .await?;
            deferred.extend(chunk_deferred);
        }
        Ok(deferred)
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
        for digest in deferred {
            let Some(entries) = recovered.get(digest).filter(|list| !list.is_empty()) else {
                continue;
            };
            let key = entries[0].1.key_value.clone();
            let Ok(address) = self.replay_record_address(&target, &key) else {
                continue;
            };
            let before = self.replay_preimage(&address).await?;
            if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                if !Self::is_live_record_compatible(&target, live) {
                    self.prune_incompatible_record(&target, &address, key, floor)
                        .await?;
                }
            }
            for (rec_stamp, mutation) in entries {
                let Some(rec_addr) = self.replay_compatible_address(&target, mutation) else {
                    continue;
                };
                self.merge_validated_record(&target, &rec_addr, mutation.clone(), rec_stamp)
                    .await?;
            }
        }
        Ok(())
    }

    async fn reconcile_one_record(
        &self,
        live_schema: &Schema,
        address: &str,
        key: KeyValue,
        floor: &ReplayStamp,
        target: Option<&Schema>,
        recovered: &RecoveredMap,
    ) -> Result<RecordAction, SchemaError> {
        if let Some(target_schema) = target {
            let metadata = self.db_ops.metadata();
            let above_floor = metadata
                .replay_winner(ReplayTarget::Record(address))
                .await?
                .is_some_and(|w| &w > floor);
            if above_floor {
                let before = self.replay_preimage(address).await?;
                if let Some(live) = before.as_deref().filter(|record| record.is_live()) {
                    if !Self::is_live_record_compatible(target_schema, live) {
                        let digest = sha256_hex(address);
                        let entries = recovered.get(&digest);
                        let live_ok = entries.is_none_or(|list| {
                            list.iter().all(|(_, m)| {
                                self.replay_compatible_address(live_schema, m).is_some()
                            })
                        });
                        if !live_ok {
                            return Ok(RecordAction::Deferred(digest));
                        }
                        self.prune_incompatible_record(live_schema, address, key, floor)
                            .await?;
                        if let Some(list) = entries {
                            for (rec_stamp, mutation) in list {
                                self.merge_validated_record(
                                    live_schema,
                                    address,
                                    mutation.clone(),
                                    rec_stamp,
                                )
                                .await?;
                            }
                        }
                        return Ok(RecordAction::Pruned(digest));
                    }
                }
            }
        }
        let del = saved_fields::as_mutation(&live_schema.name, key, None);
        self.merge_validated_record(live_schema, address, del, floor)
            .await?;
        Ok(RecordAction::Normal)
    }

    async fn prune_incompatible_record(
        &self,
        live_schema: &Schema,
        address: &str,
        key: KeyValue,
        floor: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let metadata = self.db_ops.metadata();
        let prior_delete = metadata
            .replay_slot_winner(ReplayTarget::Record(address), DELETE_SLOT)
            .await?
            .filter(|stamp| stamp > floor);
        let stamp_for_removal = prior_delete.as_ref().unwrap_or(floor);
        let mut del = saved_fields::as_mutation(&live_schema.name, key, None);
        del.imported_written_at = Some(stamp_for_removal.ordering_ms.saturating_mul(1_000_000));
        self.apply_replay_record(live_schema, del, &stamp_for_removal.writer_key)
            .await?;
        metadata
            .reset_incompatible_record_replay(address, prior_delete.as_ref())
            .await
    }

    fn is_live_record_compatible(target_schema: &Schema, live: &StoredRecord) -> bool {
        let Ok(record_keys) = target_schema.require_record_keys() else {
            return false;
        };
        let Ok(key) = Self::canonical_primary_key(target_schema, &live.key) else {
            return false;
        };
        let target = RecordTarget {
            schema: target_schema.name.clone(),
            key,
        };
        target.validate(record_keys).is_ok()
            && Metadata::record_fields_compatible(target_schema, &live.fields)
    }
}

enum RecordAction {
    Normal,
    Pruned(String),
    Deferred(String),
}
