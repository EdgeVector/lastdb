//! One step of the alternate-key work of a store: a fill or a removal.

use super::{SchemaCore, SchemaError, SchemaState};
use crate::db_operations::RecordStore;
use crate::storage::disk_pack::transaction;
use crate::storage::format::records::KeyWork;

/// What the worker does after a step.
pub(crate) enum KeyWorkStep {
    /// Nothing is left to do.
    Idle,
    /// A page was done; the next step follows at once.
    Worked,
    /// The catalog does not show the schema of a work row yet.
    Wait,
}

impl SchemaCore {
    /// Do one page of the next work row. No schema drop runs meanwhile, so a
    /// fill writes no row for a schema whose rows a drop released.
    pub(crate) async fn key_work_step(&self) -> Result<KeyWorkStep, SchemaError> {
        let _drop = self.drops.lock().await;
        let records = self.db_ops.records();
        let Some(work) = records.next_key_work().await? else {
            return Ok(KeyWorkStep::Idle);
        };
        if !work.is_fill() {
            return self.remove_key_work(&work).await;
        }
        let current = self
            .schema_and_state(&work.schema)?
            .filter(|(schema, state)| {
                *state != SchemaState::Blocked && RecordStore::declares(schema, &work)
            });
        if let Some((schema, _)) = current {
            records.fill_step(&schema, &work).await?;
            return Ok(KeyWorkStep::Worked);
        }
        self.drop_stale_fill(&work).await
    }

    /// Execute one removal step unless the stored schema now declares this key
    /// under the same id (for example, after a drop and recreate in an older snapshot).
    async fn remove_key_work(&self, work: &KeyWork) -> Result<KeyWorkStep, SchemaError> {
        let schemas = self.db_ops.schemas();
        let still_declared = transaction::scope(self.db_ops.native_runtime(), async {
            let stored = schemas.get_schema(&work.schema).await?;
            let blocked =
                schemas.get_schema_state(&work.schema).await? == Some(SchemaState::Blocked);
            if !blocked && stored.is_some_and(|schema| RecordStore::declares(&schema, work)) {
                tracing::info!(
                    target: "fold_node::database",
                    schema = %work.schema, alternate_key = %work.name,
                    "converting stale alternate-key removal to a fill because the schema declares the key"
                );
                let refill = KeyWork::fill(&work.schema, &work.name, work.id.clone());
                self.db_ops
                    .records()
                    .replace_key_work(work, Some(refill))
                    .await?;
                return Ok::<_, SchemaError>(true);
            }
            Ok(false)
        })
        .await?;
        if still_declared {
            return Ok(KeyWorkStep::Worked);
        }
        self.db_ops.records().remove_step(work).await?;
        Ok(KeyWorkStep::Worked)
    }

    /// The catalog does not declare the key of this fill. Delete the row when
    /// the stored schema does not declare it either: the schema was dropped,
    /// or a later update changed the key. When the stored schema does declare
    /// it, the catalog is about to show it, and the fill waits.
    async fn drop_stale_fill(&self, work: &KeyWork) -> Result<KeyWorkStep, SchemaError> {
        let schemas = self.db_ops.schemas();
        transaction::scope(self.db_ops.native_runtime(), async {
            let stored = schemas.get_schema(&work.schema).await?;
            let blocked =
                schemas.get_schema_state(&work.schema).await? == Some(SchemaState::Blocked);
            if !blocked && stored.is_some_and(|schema| RecordStore::declares(&schema, work)) {
                return Ok(KeyWorkStep::Wait);
            }
            tracing::info!(
                target: "fold_node::database",
                schema = %work.schema, alternate_key = %work.name,
                "the fill of an alternate key is dropped: the schema no longer declares the key"
            );
            self.db_ops.records().replace_key_work(work, None).await?;
            Ok::<_, SchemaError>(KeyWorkStep::Worked)
        })
        .await
    }
}
