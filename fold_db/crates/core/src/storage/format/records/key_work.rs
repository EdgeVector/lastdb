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

/// `sha256("lastdb:alternate-key-work:v1")`, in the form of a key id.
pub(crate) const WORK_ID: &str = disk_format::crypto::ALTERNATE_KEY_WORK_ID;
/// Most work rows one store holds. A schema has at most 16 keys, and a row
/// goes when its work is done, so a store is far below this.
pub(crate) const MAX_WORK_ROWS: usize = 4096;

/// What the worker does next for one key.
pub(crate) use disk_format::dto_store_replay::KeyWorkPhaseRow as WorkPhase;

/// One work row.
pub(crate) use disk_format::dto_store_replay::KeyWorkRow as KeyWork;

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
