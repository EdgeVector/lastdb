//! Schema drop lifecycle, shutdown drain, and crash-interrupted drop recovery.

use super::{SchemaCatalog, SchemaCore, SchemaError, SchemaState};
use crate::db_operations::schema_store::SchemaDrop;
use crate::db_operations::DbOperations;
use crate::storage::format::metadata::{ReplayStamp, SchemaReplayDrop};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use tokio::sync::OwnedMutexGuard;
use tracing::Instrument as _;

impl SchemaCore {
    /// Acquire an owned per-store schema-write guard that can move into a spawned task.
    pub async fn lock_schema_writes_owned(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.schema_writes).lock_owned().await
    }

    /// Mark this schema manager stopping and wait for any in-flight drop or schema write
    /// to finish before storage flushes and closes.
    pub async fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        let _writes = self.schema_writes.lock().await;
        let _drops = self.drops.lock().await;
    }

    /// Run a local schema drop inside a spawned runtime task holding owned `schema_writes`
    /// and `drops` guards so a cancelled caller request never strands `SchemaState::Blocked`.
    pub async fn drop_schema(
        &self,
        schema_name: &str,
        hold: Option<Box<dyn Send + 'static>>,
    ) -> Result<bool, SchemaError> {
        let write_guard = self.lock_schema_writes_owned().await;
        let dropped = self
            .drop_schemas_locked(vec![schema_name.to_owned()], write_guard, hold)
            .await?;
        Ok(!dropped.is_empty())
    }

    /// Drop one or more schemas inside a single cancellation-safe spawned task while
    /// retaining an already-acquired owned `schema_writes` guard, `drops` guard, and
    /// optional caller admission hold until every drop finishes.
    pub async fn drop_schemas_locked(
        &self,
        schema_names: Vec<String>,
        write_guard: OwnedMutexGuard<()>,
        hold: Option<Box<dyn Send + 'static>>,
    ) -> Result<Vec<String>, SchemaError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(SchemaError::Blocked("store is shutting down".into()));
        }
        let drop_guard = Arc::clone(&self.drops).lock_owned().await;
        if self.stopping.load(Ordering::Acquire) {
            return Err(SchemaError::Blocked("store is shutting down".into()));
        }
        let db_ops = Arc::clone(&self.db_ops);
        let catalog = Arc::clone(&self.catalog);
        let handle = tokio::spawn(
            async move {
                let _hold = hold;
                let _writes = write_guard;
                let _drop = drop_guard;
                let mut dropped = Vec::new();
                for name in schema_names {
                    if drop_with_receipt_on(&db_ops, &catalog, &name, None).await? {
                        dropped.push(name);
                    }
                }
                Ok(dropped)
            }
            .in_current_span(),
        );
        handle
            .await
            .map_err(|err| SchemaError::InvalidData(format!("schema drop task aborted: {err}")))?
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
        if self.stopping.load(Ordering::Acquire) {
            return Err(SchemaError::Blocked("store is shutting down".into()));
        }
        let _drop = self.drops.lock().await;
        if self.stopping.load(Ordering::Acquire) {
            return Err(SchemaError::Blocked("store is shutting down".into()));
        }
        recover_interrupted_drop_on(&self.db_ops, &self.catalog, schema_name, None).await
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
            super::publish_catalog_on(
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
            super::publish_catalog_on(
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
                super::publish_catalog_on(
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
