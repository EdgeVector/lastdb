//! The worker that fills and removes alternate keys, and what it reports.
//!
//! A schema update may add, change or remove an alternate key on a schema
//! that holds records. The update stages a work row for each such key
//! (`db_operations::record_store::key_work`). One task per store does the
//! rows a page at a time, and starts again from them when the store opens:
//! after a stop, a kill, or a restore from a snapshot taken during a fill.

use super::FoldDB;
use crate::db_operations::{DbOperations, KeyFills};
use crate::schema::key_work::KeyWorkStep;
use crate::schema::types::{Schema, SchemaError};
use crate::schema::SchemaCore;
use lastdb_model::field_key_id::alternate_field_key_id;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tracing::Instrument;

const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const LAST_BACKOFF: Duration = Duration::from_secs(60);
/// The wait for the catalog to show a schema a committed update stored.
const CATALOG_WAIT: Duration = Duration::from_millis(20);

/// One alternate key of a schema as the schema report shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AlternateKeyState {
    /// `ready`, or `filling`: LastDB is computing the entries of the records
    /// the schema held when the key was added or changed.
    pub state: &'static str,
    /// Records the fill walked. Only while filling.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub records_done: Option<u64>,
    /// Live records of the schema when the fill began. Only while filling,
    /// and absent until they are counted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub records_total: Option<u64>,
}

impl FoldDB {
    /// The state of each alternate key of `schema`, by the name a read gives
    /// in `via`: a marked field.
    #[must_use]
    pub fn alternate_key_states(&self, schema: &Schema) -> BTreeMap<String, AlternateKeyState> {
        let fills = self.db_ops.records().key_fills();
        let keys = schema.record_keys.as_ref();
        keys.into_iter()
            .flat_map(|keys| &keys.alternates)
            .filter_map(|(name, key)| Some((name, key.fields.as_ref()?)))
            .map(|(name, key)| {
                let fill = fills.state(&alternate_field_key_id(&schema.name, name, key));
                let state = AlternateKeyState {
                    state: if fill.is_some() { "filling" } else { "ready" },
                    records_done: fill.as_ref().map(|fill| fill.records_done),
                    records_total: fill.and_then(|fill| fill.records_total),
                };
                (name.clone(), state)
            })
            .collect()
    }
}

impl FoldDB {
    /// The alternate-key work this store still has to do: one row for each
    /// key it is filling and for each key whose entries it is removing. A row
    /// goes when its work is done, so an empty list means every key is filled
    /// and no entry of a removed or changed key is left.
    pub async fn alternate_key_work(&self) -> Result<serde_json::Value, SchemaError> {
        let rows = self.db_ops.records().key_work_rows().await?;
        serde_json::to_value(rows).map_err(|e| SchemaError::InvalidData(e.to_string()))
    }
}

/// Load the work rows of the store and start its worker. It stops when the
/// store stops or drops.
pub(crate) async fn spawn(db: &Arc<DbOperations>, schemas: &Arc<SchemaCore>) {
    let fills = Arc::clone(db.records().key_fills());
    match db.records().load_key_fills().await {
        Ok(true) => fills.wake(),
        Ok(false) => {}
        Err(error) => {
            // The worker reads the rows again; until then no key is marked.
            tracing::error!(%error, "the alternate-key work rows of a store could not be read at open");
            fills.wake();
        }
    }
    let schemas = Arc::downgrade(schemas);
    tokio::spawn(
        async move { run(&fills, &schemas).await }
            .instrument(tracing::info_span!("alternate_key_fill")),
    );
}

async fn run(fills: &KeyFills, schemas: &Weak<SchemaCore>) {
    let mut backoff = FIRST_BACKOFF;
    loop {
        let work = fills.idle().await;
        loop {
            let Some(core) = schemas.upgrade() else {
                return;
            };
            if fills.stopped() {
                return;
            }
            if !work {
                break;
            }
            let step = {
                let _step = fills.step().await;
                if fills.stopped() {
                    return;
                }
                core.key_work_step().await
            };
            drop(core);
            match step {
                Ok(KeyWorkStep::Worked) => {
                    backoff = FIRST_BACKOFF;
                    tokio::task::yield_now().await;
                }
                Ok(KeyWorkStep::Wait) => tokio::time::sleep(CATALOG_WAIT).await,
                Ok(KeyWorkStep::Idle) => {
                    backoff = FIRST_BACKOFF;
                    break;
                }
                Err(error) => {
                    tracing::warn!(%error, "a step of an alternate-key fill failed; it runs again");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(LAST_BACKOFF);
                }
            }
        }
    }
}
