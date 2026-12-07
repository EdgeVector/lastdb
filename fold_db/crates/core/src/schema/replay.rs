//! Schema drop lifecycle, interrupted-drop recovery, and replay compatibility checks.

use super::{
    require_explicit_record_keys, Schema, SchemaCatalog, SchemaCore, SchemaError, SchemaState,
};
use crate::db_operations::schema_store::{
    is_compatible_schema_update, merge_replay_schemas, prune_fenced_schema,
    replay_field_winners_for, resolve_fenced_merge, SchemaDrop,
};
use crate::db_operations::{AlternateIndexReport, DbOperations};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, SchemaReplayDrop, SchemaReplayFieldWinners};
use std::sync::{Arc, RwLock};
use tracing::Instrument as _;

impl SchemaCore {
    /// Run a local schema drop inside a spawned runtime task holding the per-store
    /// `drops` lock so a cancelled caller request never strands `SchemaState::Blocked`.
    pub async fn drop_schema(&self, schema_name: &str) -> Result<bool, SchemaError> {
        let drop_guard = Arc::clone(&self.drops).lock_owned().await;
        let db_ops = Arc::clone(&self.db_ops);
        let catalog = Arc::clone(&self.catalog);
        let owned_name = schema_name.to_owned();
        let handle = tokio::spawn(
            async move {
                let _drop = drop_guard;
                drop_with_receipt_on(&db_ops, &catalog, &owned_name, None).await
            }
            .in_current_span(),
        );
        handle
            .await
            .map_err(|err| SchemaError::InvalidData(format!("schema drop task aborted: {err}")))?
    }

    pub(super) fn spawn_unblock_if_idle(&self, schema_name: &str) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let Ok(drop_guard) = Arc::clone(&self.drops).try_lock_owned() else {
            return;
        };
        let db_ops = Arc::clone(&self.db_ops);
        let catalog = Arc::clone(&self.catalog);
        let owned_name = schema_name.to_owned();
        tokio::spawn(
            async move {
                let _drop = drop_guard;
                let _ = recover_interrupted_drop_on(&db_ops, &catalog, &owned_name, None).await;
            }
            .in_current_span(),
        );
    }

    /// Apply a signed schema removal once, using bounded native cleanup transactions.
    /// Returns `Ok(true)` when a stored schema was dropped and `Ok(false)` when the
    /// drop was a no-op (already applied or superseded by a newer schema winner).
    pub async fn drop_replay_schema(
        &self,
        schema_name: &str,
        receipt_id: &[u8; 32],
        digest: &[u8; 32],
        stamp: &ReplayStamp,
        fence_stamp: Option<&ReplayStamp>,
    ) -> Result<bool, SchemaError> {
        let drop_op = SchemaReplayDrop {
            id: receipt_id,
            digest,
            stamp,
            fence_stamp,
        };
        let runtime = self.db_ops.native_runtime();
        runtime
            .replay_accepted(async {
                let _drop = self.drops.lock().await;
                drop_with_receipt_on(&self.db_ops, &self.catalog, schema_name, Some(&drop_op)).await
            })
            .await
    }

    /// Complete any crash-interrupted schema drops left in `SchemaState::Blocked`
    /// when a store opens so declarations and writes never stay permanently blocked.
    pub async fn recover_blocked_schemas(&self) -> Result<(), SchemaError> {
        let mut blocked: Vec<String> = self
            .get_schema_states()?
            .into_iter()
            .filter_map(|(name, state)| (state == SchemaState::Blocked).then_some(name))
            .collect();
        blocked.sort();
        for name in blocked {
            self.ensure_unblocked(&name).await?;
        }
        Ok(())
    }

    /// Wait for any in-flight drop of `schema_name`, and finish a crash-interrupted drop
    /// so replay never stalls on `SchemaState::Blocked`.
    pub async fn ensure_unblocked(&self, schema_name: &str) -> Result<(), SchemaError> {
        if !self.is_schema_blocked(schema_name)? {
            return Ok(());
        }
        let _drop = self.drops.lock().await;
        recover_interrupted_drop_on(&self.db_ops, &self.catalog, schema_name, None).await
    }

    pub async fn replay_receipt_exists(
        &self,
        receipt_id: &[u8; 32],
        digest: &[u8; 32],
    ) -> Result<bool, SchemaError> {
        self.db_ops
            .schemas()
            .replay_receipt_exists(receipt_id, digest)
            .await
    }

    pub fn prepare_replay_schema(schema: &mut Schema) -> Result<(), SchemaError> {
        require_explicit_record_keys(schema)?;
        schema.validate()?;
        schema.ensure_field_hashes();
        Ok(())
    }

    pub fn is_compatible_update(existing: &Schema, next: &Schema) -> Result<bool, SchemaError> {
        let mut existing = existing.clone();
        let mut next = next.clone();
        existing.ensure_field_hashes();
        next.ensure_field_hashes();
        is_compatible_schema_update(&existing, &next)
    }

    /// Build per-field replay provenance for a freshly installed remote schema.
    #[must_use]
    pub fn replay_field_winners_for(
        schema: &Schema,
        stamp: &ReplayStamp,
    ) -> SchemaReplayFieldWinners {
        replay_field_winners_for(schema, stamp)
    }

    /// Merge `stored` and `incoming` symmetrically under the additive superset
    /// rule with per-field replay provenance, returning `Ok(None)` when their
    /// immutable core or overlapping fields genuinely conflict.
    pub fn merge_replay_update(
        stored: &Schema,
        incoming: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        incoming_stamp: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
        let mut stored = stored.clone();
        let mut incoming = incoming.clone();
        stored.ensure_field_hashes();
        incoming.ensure_field_hashes();
        merge_replay_schemas(
            &stored,
            &incoming,
            stored_winner,
            stored_fields,
            incoming_stamp,
        )
    }

    /// Resolve a conflict between `stored` and `incoming` when every conflicting
    /// field, type, description, or key profile in `stored` came from declarations
    /// strictly older than both `stored_winner` and `incoming_stamp`.
    pub fn resolve_fenced_merge(
        stored: &Schema,
        incoming: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        incoming_stamp: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners, ReplayStamp)>, SchemaError> {
        let mut stored = stored.clone();
        let mut incoming = incoming.clone();
        stored.ensure_field_hashes();
        incoming.ensure_field_hashes();
        resolve_fenced_merge(
            &stored,
            &incoming,
            stored_winner,
            stored_fields,
            incoming_stamp,
        )
    }

    /// Prune fields, marks, metadata, and purpose in `stored` whose provenance
    /// sits at or below `fence`, returning `Ok(None)` when nothing changed.
    pub fn prune_fenced_update(
        stored: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        fence: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
        let mut stored = stored.clone();
        stored.ensure_field_hashes();
        prune_fenced_schema(&stored, stored_winner, stored_fields, fence)
    }

    /// Persist a fence-reconciled schema inside an active replay transaction,
    /// scheduling alternate-key removals or promoted fills and updating the
    /// in-memory catalog on commit.
    pub async fn replace_reconciled_schema(&self, mut schema: Schema) -> Result<(), SchemaError> {
        require_explicit_record_keys(&schema)?;
        schema.validate()?;
        schema.ensure_field_hashes();
        transaction::scope(self.db_ops.native_runtime(), async {
            let existing = self.db_ops.schemas().get_schema(&schema.name).await?;
            super::stamp_identity_for_load(&mut schema, existing.as_ref());
            let name = schema.name.clone();
            self.db_ops
                .schemas()
                .replace_reconciled_schema(&name, &schema)
                .await?;
            if let Some(stored) = &existing {
                self.db_ops
                    .records()
                    .stage_key_changes(stored, &schema)
                    .await?;
            }
            let state = match self.db_ops.schemas().get_schema_state(&name).await? {
                Some(st) => st,
                None => self.get_schema_and_state(&name)?.1,
            };
            self.publish_catalog(name, Some(schema), state)
        })
        .await
    }

    /// Check (`rebuild` false) or rebuild the alternate-key index rows of one
    /// installed schema from its records. No schema drop runs meanwhile, so a
    /// rebuild writes no row for a schema whose rows a drop released.
    pub async fn alternate_index(
        &self,
        schema_name: &str,
        rebuild: bool,
    ) -> Result<AlternateIndexReport, SchemaError> {
        let _drop = self.drops.lock().await;
        let Some((schema, state)) = self.schema_and_state(schema_name)? else {
            return Err(SchemaError::InvalidData(format!(
                "Schema '{schema_name}' not found"
            )));
        };
        if state == SchemaState::Blocked {
            return Err(SchemaError::Blocked(format!(
                "Schema '{schema_name}' is blocked by a drop"
            )));
        }
        let records = self.db_ops.records();
        if rebuild {
            records.rebuild_alternate_index(&schema).await
        } else {
            records.check_alternate_index(&schema).await
        }
    }

    /// The installed schemas that declare alternate keys, by name.
    pub fn schemas_with_alternate_keys(&self) -> Result<Vec<String>, SchemaError> {
        let mut names: Vec<String> = self
            .get_schemas_with_states()?
            .into_iter()
            .filter(|s| s.state != SchemaState::Blocked)
            .filter(|s| {
                s.schema
                    .record_keys
                    .as_ref()
                    .is_some_and(|keys| !keys.alternates.is_empty())
            })
            .map(|s| s.schema.name.clone())
            .collect();
        names.sort();
        Ok(names)
    }
}

async fn drop_with_receipt_on(
    db_ops: &Arc<DbOperations>,
    catalog: &Arc<RwLock<Arc<SchemaCatalog>>>,
    schema_name: &str,
    replay: Option<&SchemaReplayDrop<'_>>,
) -> Result<bool, SchemaError> {
    recover_interrupted_drop_on(db_ops, catalog, schema_name, replay).await?;
    let SchemaDrop::Ready(schema) = db_ops
        .schemas()
        .block_for_drop(schema_name, replay, |s| {
            SchemaCore::publish_catalog_on(
                db_ops,
                catalog,
                schema_name.to_owned(),
                s.cloned(),
                SchemaState::Blocked,
            )
        })
        .await?
    else {
        return Ok(false);
    };
    if let Some(schema) = schema {
        let r = db_ops.records().release_schema_rows(&schema).await?;
        tracing::info!(
            target: "fold_node::database",
            schema = schema_name,
            records = r.records,
            alternates = r.alternates,
            "schema drop released the stored rows of the schema"
        );
    }
    db_ops
        .schemas()
        .drop_reserved_schema(schema_name, replay, || {
            SchemaCore::publish_catalog_on(
                db_ops,
                catalog,
                schema_name.to_owned(),
                None,
                SchemaState::Available,
            )
        })
        .await
}

async fn recover_interrupted_drop_on(
    db_ops: &Arc<DbOperations>,
    catalog: &Arc<RwLock<Arc<SchemaCatalog>>>,
    schema_name: &str,
    current: Option<&SchemaReplayDrop<'_>>,
) -> Result<(), SchemaError> {
    let schemas = db_ops.schemas();
    let blocked = schemas.get_schema_state(schema_name).await? == Some(SchemaState::Blocked);
    let pending = schemas.pending_drop_intent(schema_name).await?;
    if !blocked && pending.is_none() {
        return Ok(());
    }
    if let (Some(op), Some((id, digest))) = (current, pending) {
        if (&id, &digest) == (op.id, op.digest) {
            return Ok(());
        }
    }
    let complete = async {
        if let Some(schema) = schemas.get_schema(schema_name).await? {
            let r = db_ops.records().release_schema_rows(&schema).await?;
            tracing::info!(
                target: "fold_node::database",
                schema = schema_name,
                records = r.records,
                alternates = r.alternates,
                "recovered interrupted schema drop"
            );
        }
        schemas
            .finish_interrupted_drop(schema_name, pending, || {
                SchemaCore::publish_catalog_on(
                    db_ops,
                    catalog,
                    schema_name.to_owned(),
                    None,
                    SchemaState::Available,
                )
            })
            .await
    };
    if pending.is_some() {
        db_ops.native_runtime().replay_accepted(complete).await
    } else {
        complete.await
    }
}
