//! Schema floor and target-compatibility reconciliation for stored replay records.

use super::{saved_fields, MutationManager};
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Schema};
use crate::schema::SchemaError;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

impl MutationManager {
    /// Reconcile stored records of `schema_name` against a raised `drop-winner` floor
    /// (and optional reconciled `target` schema) in bounded transactions:
    /// - records and attachments at or below `floor` are deleted at `floor`;
    /// - when `target` is given, live records strictly above `floor` whose fields
    ///   fail `target`'s field set or field types are removed along with their replay
    ///   stamps so both arrival orders converge identically.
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
        let metadata = self.db_ops.metadata();
        let winner = metadata
            .replay_winner(ReplayTarget::Record(address))
            .await?;
        if let Some(target) = target.filter(|_| winner.as_ref().is_some_and(|held| held > floor)) {
            let before = self.replay_preimage(address).await?;
            if let Some(live) = before
                .as_deref()
                .filter(|record| record.is_live() && !fields_compatible(target, &record.fields))
            {
                let mut del = saved_fields::as_mutation(&live_schema.name, key, None);
                del.imported_written_at = live
                    .written_at()
                    .or(Some(floor.ordering_ms.saturating_mul(1_000_000)));
                self.apply_replay_record(live_schema, del, &floor.writer_key)
                    .await?;
                return metadata.clear_record_replay(address).await;
            }
        }
        // Reconcile both records at/below `floor` and any pre-fence attachment slots
        // (`FILE_SLOT` / `INLINE_SLOT`) on compatible records whose fields beat `floor`.
        let del = saved_fields::as_mutation(&live_schema.name, key, None);
        self.merge_validated_record(live_schema, address, del, floor)
            .await
    }
}

fn fields_compatible(schema: &Schema, fields: &BTreeMap<String, Value>) -> bool {
    fields.iter().all(|(field, value)| {
        schema.fields.iter().flatten().any(|f| f == field)
            && schema.get_field_type(field).validate(value).is_ok()
    })
}
