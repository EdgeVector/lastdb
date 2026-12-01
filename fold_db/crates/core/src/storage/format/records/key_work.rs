//! Work rows of the alternate-key index: a key to fill from the records, or a
//! key whose entries are to be removed.
//!
//! A schema update that adds, changes or removes an alternate key stages one
//! row for each key whose own id changed, in the transaction that stores the
//! schema. One worker per store does the work a page at a time and saves its
//! place in the row, in the write scope of the page. The row is gone when the
//! work is done.
//!
//! The rows live in the `ak:` family under one fixed id, [`WORK_ID`], that no
//! key of any schema has: `ak:<WORK_ID>:<key id>\0`. They are rows of the
//! store, so a snapshot taken during a fill carries them and the restored
//! device resumes. A build without this module never reads that id: every
//! reader of the family names the id of a declared key.

use super::{inv, RecordFormat};
use crate::schema::types::SchemaError;
use crate::storage::KvMutation;
use lastdb_model::field_key_id::ALTERNATE_ENTRY_PREFIX;
use lastdb_model::kind_partition::exact_prefix_bounds;
use serde::{Deserialize, Serialize};

/// `sha256("lastdb:alternate-key-work:v1")`, in the form of a key id.
pub(crate) const WORK_ID: &str = "48wzG0d8ZbXFyeaajru1tsIeSjp9km2J7hbtlfEwi5g";
/// Most work rows one store holds. A schema has at most 16 keys, and a row
/// goes when its work is done, so a store is far below this.
pub(crate) const MAX_WORK_ROWS: usize = 4096;

/// What the worker does next for one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkPhase {
    /// Fill: count the records of the schema, for the progress report.
    Count,
    /// Fill: delete each entry that no record owns.
    Rows,
    /// Fill: write the entry of each record that lacks it.
    Records,
    /// Remove: delete every entry under the id.
    Remove,
}

/// One work row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeyWork {
    /// The id the entries of the key are addressed by.
    pub id: String,
    pub schema: String,
    /// The name of the key in the schema: a marked field, or a named key.
    pub name: String,
    pub phase: WorkPhase,
    /// The last row or record of the phase that is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Records walked by a fill, or entries deleted by a removal.
    #[serde(default)]
    pub done: u64,
    /// Live records of the schema, counted when the fill began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
}

impl KeyWork {
    pub(crate) fn fill(schema: &str, name: &str, id: String) -> Self {
        Self::new(schema, name, id, WorkPhase::Count)
    }

    pub(crate) fn remove(schema: &str, name: &str, id: String) -> Self {
        Self::new(schema, name, id, WorkPhase::Remove)
    }

    fn new(schema: &str, name: &str, id: String, phase: WorkPhase) -> Self {
        Self {
            id,
            schema: schema.to_owned(),
            name: name.to_owned(),
            phase,
            after: None,
            done: 0,
            total: None,
        }
    }

    pub(crate) fn is_fill(&self) -> bool {
        self.phase != WorkPhase::Remove
    }

    /// The prefix of every entry under the id of this row.
    pub(crate) fn entry_prefix(&self) -> String {
        format!("{ALTERNATE_ENTRY_PREFIX}{}:", self.id)
    }
}

fn row_key(id: &str) -> String {
    format!("{ALTERNATE_ENTRY_PREFIX}{WORK_ID}:{id}\0")
}

impl RecordFormat {
    /// Every work row of the store, in the order of the key ids.
    pub(crate) async fn key_work_rows(&self) -> Result<Vec<KeyWork>, SchemaError> {
        let (start, end) = exact_prefix_bounds(&format!("{ALTERNATE_ENTRY_PREFIX}{WORK_ID}:"));
        let rows = self
            .main
            .scan_range_paged(start.as_bytes(), end.as_bytes(), MAX_WORK_ROWS)
            .await?;
        rows.iter()
            .map(|(_, value)| {
                serde_json::from_slice(value)
                    .map_err(|_| inv("an alternate-key work row is unreadable"))
            })
            .collect()
    }

    /// The work row of one key id, when there is one.
    pub(crate) async fn key_work(&self, id: &str) -> Result<Option<KeyWork>, SchemaError> {
        let Some(value) = self.main.get(row_key(id).as_bytes()).await? else {
            return Ok(None);
        };
        serde_json::from_slice(&value)
            .map(Some)
            .map_err(|_| inv("an alternate-key work row is unreadable"))
    }

    /// Put and delete work rows in the caller's write scope.
    pub(crate) async fn stage_key_work(
        &self,
        puts: &[KeyWork],
        deletes: &[String],
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        let mut rows = Vec::with_capacity(puts.len() + deletes.len());
        for id in deletes {
            rows.push(KvMutation::delete(row_key(id)));
        }
        for work in puts {
            let value =
                serde_json::to_vec(work).map_err(|_| inv("encode an alternate-key work row"))?;
            rows.push(KvMutation::put(row_key(&work.id), value));
        }
        if !rows.is_empty() {
            self.main.batch_mutate(rows).await?;
        }
        Ok(())
    }

    /// Delete entries under the id of a removal, in the caller's write scope.
    /// The entries are derived from the records: nothing is signed for the spool.
    pub(crate) async fn delete_key_entries(
        &self,
        work: &KeyWork,
        keys: Vec<Vec<u8>>,
    ) -> Result<(), SchemaError> {
        self.require_scope()?;
        let prefix = work.entry_prefix();
        if work.id == WORK_ID || keys.iter().any(|key| !key.starts_with(prefix.as_bytes())) {
            return Err(inv("an alternate row has a different owner or family"));
        }
        let rows: Vec<KvMutation> = keys.into_iter().map(KvMutation::delete).collect();
        if !rows.is_empty() {
            self.main.batch_mutate(rows).await?;
        }
        Ok(())
    }
}
