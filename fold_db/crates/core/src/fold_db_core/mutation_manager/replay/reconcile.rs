//! Schema floor and target-compatibility reconciliation for stored replay records and attachments.

use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{Metadata, ReplayStamp, ReplayTarget, DELETE_SLOT};
use lastdb_model::record_replacement::RecordTarget;
use lastdb_model::record_value::StoredRecord;
use std::sync::Arc;

impl MutationManager {
    /// Reconcile stored records of `schema_name` against a raised `drop-winner` floor
    /// in bounded transactions, removing records and attachments at or below `floor`
    /// and pruning any post-floor records incompatible with `target` when inherited
    /// schema fields are pruned by a schema fence.
    pub async fn reconcile_replay_schema_floor(
        &self,
        schema_name: &str,
        floor: &ReplayStamp,
        target: Option<&Schema>,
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
            if !pairs.is_empty() {
                runtime
                    .replay_accepted(transaction::scope(Arc::clone(&runtime), async {
                        let Some(live_schema) = self.resolve_replay_schema(schema_name).await?
                        else {
                            return Ok(());
                        };
                        for (hash, range) in &pairs {
                            let key =
                                KeyValue::new(Some(hash.clone()), ranged.then(|| range.clone()));
                            let Ok(address) = self.replay_record_address(&live_schema, &key) else {
                                continue;
                            };
                            self.reconcile_one_record(&live_schema, &address, key, floor, target)
                                .await?;
                        }
                        Ok::<(), SchemaError>(())
                    }))
                    .await?;
            }
            if !has_more {
                break;
            }
            cursor = next;
        }
        saved_fields::reconcile_saved_replay_floor(self, schema_name, floor, target).await
    }

    async fn reconcile_one_record(
        &self,
        live_schema: &Schema,
        address: &str,
        key: KeyValue,
        floor: &ReplayStamp,
        target: Option<&Schema>,
    ) -> Result<(), SchemaError> {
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
                        return self
                            .prune_incompatible_record(live_schema, address, key, floor)
                            .await;
                    }
                }
            }
        }
        let del = saved_fields::as_mutation(&live_schema.name, key, None);
        self.merge_validated_record(live_schema, address, del, floor)
            .await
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
