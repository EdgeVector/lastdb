//! The work of an alternate key that a schema update added, changed or removed.
//!
//! [`RecordStore::stage_key_changes`] compares the id of each key before and
//! after a schema update and stages one work row for each id that came or
//! went, in the transaction that stores the schema. A fill is the rebuild of
//! `alternates.rs` for one key: delete each entry no record owns, then write
//! the entry of each record that lacks it. A removal deletes every entry under
//! the old id.
//!
//! Each step is one page in one write scope. The scope reads the work row
//! again and does nothing when it is no longer the row the step began from:
//! a later schema update replaced it. The page and the place the row saves
//! commit together, so a stop at any point resumes from the row. Writes
//! compute the entries of the records they touch from the schema they see, so
//! a fill only has to reach the records nobody writes.

use super::alternates::PAGE_ROWS;
use super::{invalid, reads, KeyFills, RangeWalk, RecordStore};
use crate::schema::types::{Schema, SchemaError};
use crate::storage::disk_pack::transaction;
use crate::storage::format::records::{KeyWork, WorkPhase};
use crate::storage::format::SCHEMA_RELEASE_ROWS;
use crate::storage::StorageError;
use lastdb_model::field_key_id::alternate_field_key_id;
use lastdb_model::kind_partition::exact_prefix_bounds;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Rows one read of the count asks for.
const COUNT_ROWS: usize = 1024;

/// The id of each alternate key of `schema`, by its name.
fn key_ids(schema: &Schema) -> BTreeMap<String, String> {
    let keys = schema.record_keys.as_ref();
    keys.into_iter()
        .flat_map(|keys| &keys.alternates)
        .filter_map(|(name, key)| {
            let id = alternate_field_key_id(&schema.name, name, key.fields.as_ref()?);
            Some((name.clone(), id))
        })
        .collect()
}

fn record_bounds(schema: &Schema) -> (String, String) {
    exact_prefix_bounds(&format!(
        "{RECORD_PREFIX}{}:",
        record_space_uuid(&schema.name)
    ))
}

fn last_text(keys: &[Vec<u8>]) -> Result<Option<String>, SchemaError> {
    keys.last()
        .map(|key| String::from_utf8(key.clone()).map_err(|_| invalid("a store key is not text")))
        .transpose()
}

impl RecordStore {
    /// The alternate keys this store is filling.
    #[must_use]
    pub fn key_fills(&self) -> &Arc<KeyFills> {
        &self.fills
    }

    /// Whether `schema` declares the key of this fill under the same id.
    pub(crate) fn declares(schema: &Schema, work: &KeyWork) -> bool {
        key_ids(schema).get(&work.name) == Some(&work.id)
    }

    /// Stage the work of every key whose id differs between `before` and
    /// `after`, in the caller's write scope: the one that stores `after`.
    pub(crate) async fn stage_key_changes(
        &self,
        before: &Schema,
        after: &Schema,
    ) -> Result<(), SchemaError> {
        let (old, new) = (key_ids(before), key_ids(after));
        let mut rows = Vec::new();
        for (name, id) in &old {
            if new.get(name) != Some(id) {
                rows.push(KeyWork::remove(&before.name, name, id.clone()));
            }
        }
        for (name, id) in &new {
            if old.get(name) != Some(id) {
                rows.push(KeyWork::fill(&after.name, name, id.clone()));
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        // The mark comes before the commit: no read sees the key without it.
        self.fills.mark(&rows);
        self.format.stage_key_work(&rows, &[]).await?;
        let fills = Arc::clone(&self.fills);
        transaction::after_commit(&self.runtime, async move {
            fills.wake();
            Ok::<_, StorageError>(())
        })?;
        Ok(())
    }

    /// Delete every pending alternate-key work row belonging to `schema_name`
    /// when that schema is dropped.
    pub(crate) async fn clear_schema_key_work(&self, schema_name: &str) -> Result<(), SchemaError> {
        self.in_write_scope(async {
            let rows = self.format.key_work_rows().await?;
            let stale: Vec<String> = rows
                .iter()
                .filter(|work| work.schema == schema_name)
                .map(|work| work.id.clone())
                .collect();
            if !stale.is_empty() {
                self.format.stage_key_work(&[], &stale).await?;
                let remaining: Vec<KeyWork> = rows
                    .into_iter()
                    .filter(|work| work.schema != schema_name)
                    .collect();
                let fills = Arc::clone(&self.fills);
                transaction::after_commit(&self.runtime, async move {
                    fills.reconcile(&remaining);
                    Ok::<_, StorageError>(())
                })?;
            }
            Ok::<_, SchemaError>(())
        })
        .await
    }

    /// Convert any lingering removal work rows for alternate keys declared by a
    /// newly created schema into fills (whose `Rows` phase sweeps orphans), in
    /// the caller's write scope.
    pub(crate) async fn clear_declared_removals(&self, schema: &Schema) -> Result<(), SchemaError> {
        let declared = key_ids(schema);
        if declared.is_empty() {
            return Ok(());
        }
        let mut refills = Vec::new();
        for (name, id) in declared {
            if self
                .format
                .key_work(&id)
                .await?
                .is_some_and(|work| !work.is_fill())
            {
                refills.push(KeyWork::fill(&schema.name, &name, id));
            }
        }
        if !refills.is_empty() {
            self.fills.mark(&refills);
            self.format.stage_key_work(&refills, &[]).await?;
            let fills = Arc::clone(&self.fills);
            transaction::after_commit(&self.runtime, async move {
                fills.wake();
                Ok::<_, StorageError>(())
            })?;
        }
        Ok(())
    }

    /// The work rows of the store in one read view: keys being filled, and
    /// keys whose entries are being removed.
    pub(crate) async fn key_work_rows(&self) -> Result<Vec<KeyWork>, SchemaError> {
        self.record_read_scope(self.format.key_work_rows()).await
    }

    /// Read the work rows a store opens with. `true` when it holds any.
    pub(crate) async fn load_key_fills(&self) -> Result<bool, SchemaError> {
        let rows = self.key_work_rows().await?;
        self.fills.reconcile(&rows);
        Ok(!rows.is_empty())
    }

    /// The next work row: a fill before a removal. The rows are read in a
    /// write scope, after every schema update that staged one.
    pub(crate) async fn next_key_work(&self) -> Result<Option<KeyWork>, SchemaError> {
        self.in_write_scope(async {
            let rows = self.format.key_work_rows().await?;
            self.fills.reconcile(&rows);
            Ok::<_, SchemaError>(rows.into_iter().min_by_key(|work| !work.is_fill()))
        })
        .await
    }

    /// One step of the fill of a key that `schema` declares under `work.id`.
    pub(crate) async fn fill_step(
        &self,
        schema: &Schema,
        work: &KeyWork,
    ) -> Result<(), SchemaError> {
        match work.phase {
            WorkPhase::Count => self.fill_count(schema, work).await,
            WorkPhase::Rows => self.fill_rows(schema, work).await,
            WorkPhase::Records => self.fill_records(schema, work).await,
            WorkPhase::Remove => Ok(()),
        }
    }

    async fn fill_count(&self, schema: &Schema, work: &KeyWork) -> Result<(), SchemaError> {
        let (start, end) = record_bounds(schema);
        let mut walk = RangeWalk::new(start.as_bytes(), end.as_bytes(), COUNT_ROWS);
        let mut total = 0u64;
        while !walk.done() {
            for (_, value) in self.walk_step(&mut walk).await? {
                total += u64::from(reads::decode(&value)?.is_live());
            }
        }
        let next = KeyWork {
            phase: WorkPhase::Rows,
            total: Some(total),
            ..work.clone()
        };
        self.replace_key_work(work, Some(next)).await
    }

    async fn fill_rows(&self, schema: &Schema, work: &KeyWork) -> Result<(), SchemaError> {
        let (start, end) = exact_prefix_bounds(&work.entry_prefix());
        let keys = self.keys_after(&start, &end, work, PAGE_ROWS).await?;
        let mut next = work.clone();
        next.after = last_text(&keys)?;
        if keys.is_empty() {
            next.phase = WorkPhase::Records;
            return self.replace_key_work(work, Some(next)).await;
        }
        let page = async {
            if self.format.key_work(&work.id).await?.as_ref() != Some(work) {
                return Ok(false);
            }
            self.alternate_rows_page(schema, &work.name, keys, true)
                .await?;
            let rows = std::slice::from_ref(&next);
            self.format.stage_key_work(rows, &[]).await?;
            Ok::<_, SchemaError>(true)
        };
        if self.in_write_scope(page).await? {
            self.fills.progress(&next);
        }
        Ok(())
    }

    async fn fill_records(&self, schema: &Schema, work: &KeyWork) -> Result<(), SchemaError> {
        let (start, end) = record_bounds(schema);
        let keys = self.keys_after(&start, &end, work, PAGE_ROWS).await?;
        if keys.is_empty() {
            tracing::info!(
                target: "fold_node::database",
                schema = %work.schema, alternate_key = %work.name,
                records = work.done, counted = ?work.total,
                "an alternate key is filled from the records"
            );
            return self.replace_key_work(work, None).await;
        }
        let mut next = work.clone();
        next.after = last_text(&keys)?;
        let names = [work.name.clone()];
        let page = async {
            if self.format.key_work(&work.id).await?.as_ref() != Some(work) {
                return Ok(None);
            }
            let report = self
                .alternate_records_page(schema, &names, keys, true)
                .await?;
            next.done += report.records;
            let rows = std::slice::from_ref(&next);
            self.format.stage_key_work(rows, &[]).await?;
            Ok::<_, SchemaError>(Some(next))
        };
        if let Some(next) = self.in_write_scope(page).await? {
            self.fills.progress(&next);
        }
        Ok(())
    }

    /// One step of a removal: a page of the entries under the old id.
    pub(crate) async fn remove_step(&self, work: &KeyWork) -> Result<(), SchemaError> {
        let (start, end) = exact_prefix_bounds(&work.entry_prefix());
        let keys = self
            .keys_after(&start, &end, work, SCHEMA_RELEASE_ROWS)
            .await?;
        if keys.is_empty() {
            tracing::info!(
                target: "fold_node::database",
                schema = %work.schema, alternate_key = %work.name, entries = work.done,
                "the entries of a removed or changed alternate key are deleted"
            );
            return self.replace_key_work(work, None).await;
        }
        let mut next = work.clone();
        next.after = last_text(&keys)?;
        next.done += keys.len() as u64;
        let page = async {
            if self.format.key_work(&work.id).await?.as_ref() != Some(work) {
                return Ok(());
            }
            self.format.delete_key_entries(work, keys).await?;
            let rows = std::slice::from_ref(&next);
            self.format.stage_key_work(rows, &[]).await
        };
        self.in_write_scope(page).await
    }

    /// Put `next` in the place of the row `work`, or delete the row for
    /// `None`: its work is done. Nothing changes when the row is no longer
    /// `work`. Call it inside a write scope to join that scope.
    pub(crate) async fn replace_key_work(
        &self,
        work: &KeyWork,
        next: Option<KeyWork>,
    ) -> Result<(), SchemaError> {
        let replace = async {
            if self.format.key_work(&work.id).await?.as_ref() != Some(work) {
                return Ok(false);
            }
            let (format, gone) = (&self.format, std::slice::from_ref(&work.id));
            match &next {
                Some(next) => {
                    format
                        .stage_key_work(std::slice::from_ref(next), &[])
                        .await?;
                }
                None => format.stage_key_work(&[], gone).await?,
            }
            Ok::<_, SchemaError>(true)
        };
        if !self.in_write_scope(replace).await? {
            return Ok(());
        }
        match &next {
            Some(next) if next.is_fill() && !work.is_fill() => {
                self.fills.mark(std::slice::from_ref(next));
                self.fills.wake();
            }
            Some(next) => self.fills.progress(next),
            None if work.is_fill() => self.fills.clear(&work.id),
            None => {}
        }
        Ok(())
    }

    /// The next keys of a phase, after the place the row saved.
    async fn keys_after(
        &self,
        start: &str,
        end: &str,
        work: &KeyWork,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, SchemaError> {
        let from = match &work.after {
            Some(last) => format!("{last}\0"),
            None => start.to_owned(),
        };
        let mut walk = RangeWalk::new(from.as_bytes(), end.as_bytes(), limit);
        while !walk.done() {
            let keys = self.walk_keys(&mut walk).await?;
            if !keys.is_empty() {
                return Ok(keys);
            }
        }
        Ok(Vec::new())
    }
}
