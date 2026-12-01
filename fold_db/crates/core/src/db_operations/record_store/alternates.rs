//! Check and rebuild of the alternate-key index rows of one schema.
//!
//! The index is derived data: each live record has its alternate addresses
//! (computed from its fields),
//! and each address has one `ak:` row that points at the record.
//! A check compares the two and changes nothing. A rebuild deletes each row
//! that no live record owns and writes each row a live record lacks, so the
//! index is again what `encode_alternates` gives for the stored records.
//!
//! Both walk a page at a time. A rebuild page reads its rows and records
//! again inside one write scope and commits there, so no mutation runs
//! between the read and the write: the index is consistent after every page.
//! A rebuild that stops early leaves the pages it finished repaired and the
//! others as they were. Running it again finishes the work.

use super::{invalid, reads, RangeWalk, RecordStore};
use crate::schema::types::{Schema, SchemaError};
use crate::storage::format::records::AlternateEntry;
use lastdb_model::field_key_id::{schema_key_id, ALTERNATE_ENTRY_PREFIX};
use lastdb_model::kind_partition::exact_prefix_bounds;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use lastdb_model::record_value::StoredRecord;
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::time::Instant;

/// Most index rows one page examines.
pub(super) const PAGE_ROWS: usize = 128;
/// Most index rows one page of records writes.
const PAGE_WRITES: usize = 1024;

/// What a check or a rebuild of one schema found and did.
#[derive(Debug, Default, Clone, Serialize)]
pub struct AlternateIndexReport {
    pub schema: String,
    /// The alternate keys the schema declares.
    pub alternate_keys: usize,
    /// Live records walked.
    pub records: u64,
    /// Index rows walked.
    pub rows: u64,
    /// Alternate addresses of live records that have no row.
    pub missing_rows: u64,
    /// Rows whose record is absent.
    pub rows_without_record: u64,
    /// Rows whose record now has another address under that key, or that are unreadable.
    pub rows_not_matching: u64,
    /// Rows a rebuild deleted. A check deletes none.
    pub rows_deleted: u64,
    /// Rows a rebuild wrote. A check writes none.
    pub rows_written: u64,
    pub millis: u64,
}

impl AlternateIndexReport {
    fn add(&mut self, page: &Self) {
        self.records += page.records;
        self.rows += page.rows;
        self.missing_rows += page.missing_rows;
        self.rows_without_record += page.rows_without_record;
        self.rows_not_matching += page.rows_not_matching;
        self.rows_deleted += page.rows_deleted;
        self.rows_written += page.rows_written;
    }
}

impl RecordStore {
    /// Compare the index rows of `schema` with its records. Changes nothing.
    /// Each page is one read view, so a write during the check is seen whole or not at all.
    pub(crate) async fn check_alternate_index(
        &self,
        schema: &Schema,
    ) -> Result<AlternateIndexReport, SchemaError> {
        self.walk_alternate_index(schema, false).await
    }

    /// Make the index rows of `schema` match its records.
    pub(crate) async fn rebuild_alternate_index(
        &self,
        schema: &Schema,
    ) -> Result<AlternateIndexReport, SchemaError> {
        self.walk_alternate_index(schema, true).await
    }

    async fn walk_alternate_index(
        &self,
        schema: &Schema,
        repair: bool,
    ) -> Result<AlternateIndexReport, SchemaError> {
        let started = Instant::now();
        let names: Vec<String> = schema
            .require_record_keys()?
            .alternates
            .iter()
            .filter(|(_, key)| key.fields.is_some())
            .map(|(name, _)| name.clone())
            .collect();
        let mut out = AlternateIndexReport {
            schema: schema.name.clone(),
            alternate_keys: names.len(),
            ..AlternateIndexReport::default()
        };
        if names.is_empty() {
            return Ok(out);
        }
        // Rows first: a row no record owns goes before the records are walked.
        for name in &names {
            let id = schema_key_id(schema, name)
                .ok_or_else(|| invalid("alternate key is not declared"))?;
            let prefix = format!("{ALTERNATE_ENTRY_PREFIX}{id}:");
            let (start, end) = exact_prefix_bounds(&prefix);
            let mut walk = RangeWalk::new(start.as_bytes(), end.as_bytes(), PAGE_ROWS);
            while !walk.done() {
                let keys = self.walk_keys(&mut walk).await?;
                if keys.is_empty() {
                    continue;
                }
                let page = self.alternate_rows_page(schema, name, keys, repair);
                let page = if repair {
                    self.in_write_scope(page).await?
                } else {
                    self.record_read_scope(page).await?
                };
                out.add(&page);
            }
        }
        let base = format!("{RECORD_PREFIX}{}:", record_space_uuid(&schema.name));
        let (start, end) = exact_prefix_bounds(&base);
        let per_page = (PAGE_WRITES / names.len()).clamp(1, PAGE_ROWS);
        let mut walk = RangeWalk::new(start.as_bytes(), end.as_bytes(), per_page);
        while !walk.done() {
            let keys = self.walk_keys(&mut walk).await?;
            if keys.is_empty() {
                continue;
            }
            let page = self.alternate_records_page(schema, &names, keys, repair);
            let page = if repair {
                self.in_write_scope(page).await?
            } else {
                self.record_read_scope(page).await?
            };
            out.add(&page);
        }
        out.millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(out)
    }

    pub(super) async fn walk_keys(
        &self,
        walk: &mut RangeWalk,
    ) -> Result<Vec<Vec<u8>>, SchemaError> {
        Ok(self
            .walk_step(walk)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect())
    }

    /// One page of the rows of one alternate key, each against its record.
    pub(super) async fn alternate_rows_page(
        &self,
        schema: &Schema,
        name: &str,
        keys: Vec<Vec<u8>>,
        repair: bool,
    ) -> Result<AlternateIndexReport, SchemaError> {
        let mut out = AlternateIndexReport::default();
        let stored = self.reader().get_many(keys.clone()).await?;
        if stored.len() != keys.len() {
            return Err(invalid("the alternate row read batch is incomplete"));
        }
        // A row deleted since the walk read it is not there to examine.
        let mut rows = Vec::with_capacity(keys.len());
        let mut wanted = BTreeSet::new();
        for (key, value) in keys.into_iter().zip(stored) {
            let Some(value) = value else { continue };
            let owner = serde_json::from_slice::<AlternateEntry>(&value)
                .ok()
                .and_then(|entry| {
                    let address = self.record_address(schema, &entry.primary).ok()?;
                    Some((entry, address))
                });
            if let Some((_, address)) = &owner {
                wanted.insert(address.as_str().to_owned());
            }
            rows.push((key, value, owner));
        }
        out.rows = rows.len() as u64;
        let records = self.live_records(wanted).await?;
        let mut deletes = Vec::new();
        for (key, value, owner) in rows {
            let Some((entry, address)) = owner else {
                out.rows_not_matching += 1;
                deletes.push(key);
                continue;
            };
            let Some(record) = records.get(address.as_str()) else {
                out.rows_without_record += 1;
                deletes.push(key);
                continue;
            };
            let current = record.alternate_address(schema, name);
            let same = current.as_ref() == Some(&entry.matched)
                && self
                    .format
                    .alternate_row(schema, name, &address, &entry.matched)
                    .is_ok_and(|(k, v)| k.as_bytes() == key.as_slice() && v == value);
            if !same {
                out.rows_not_matching += 1;
                deletes.push(key);
            }
        }
        if repair && !deletes.is_empty() {
            out.rows_deleted = deletes.len() as u64;
            self.format
                .stage_alternate_rows(schema, deletes, Vec::new())
                .await?;
        }
        Ok(out)
    }

    /// One page of records, each alternate address against its row.
    pub(super) async fn alternate_records_page(
        &self,
        schema: &Schema,
        names: &[String],
        keys: Vec<Vec<u8>>,
        repair: bool,
    ) -> Result<AlternateIndexReport, SchemaError> {
        let mut out = AlternateIndexReport::default();
        let stored = self.reader().get_many(keys.clone()).await?;
        if stored.len() != keys.len() {
            return Err(invalid("the record read batch is incomplete"));
        }
        let mut expected = Vec::new();
        for (key, value) in keys.into_iter().zip(stored) {
            let Some(value) = value else { continue };
            let record = reads::decode(&value)?;
            if !record.is_live() {
                continue;
            }
            out.records += 1;
            let address = self.record_address(schema, &record.key)?;
            if address.as_str().as_bytes() != key.as_slice() {
                return Err(invalid("a stored record is not at the address of its key"));
            }
            for name in names {
                if let Some(matched) = record.alternate_address(schema, name) {
                    expected.push(
                        self.format
                            .alternate_row(schema, name, &address, &matched)?,
                    );
                }
            }
        }
        if expected.is_empty() {
            return Ok(out);
        }
        let asked = expected
            .iter()
            .map(|(key, _)| key.as_bytes().to_vec())
            .collect();
        let have = self.reader().get_many(asked).await?;
        if have.len() != expected.len() {
            return Err(invalid("the alternate row read batch is incomplete"));
        }
        let mut puts = Vec::new();
        for ((key, value), row) in expected.into_iter().zip(have) {
            if row.as_deref() != Some(value.as_slice()) {
                out.missing_rows += 1;
                puts.push((key, value));
            }
        }
        if repair && !puts.is_empty() {
            out.rows_written = puts.len() as u64;
            self.format
                .stage_alternate_rows(schema, Vec::new(), puts)
                .await?;
        }
        Ok(out)
    }

    /// The live records at these addresses, by address.
    async fn live_records(
        &self,
        addresses: BTreeSet<String>,
    ) -> Result<HashMap<String, StoredRecord>, SchemaError> {
        let addresses: Vec<String> = addresses.into_iter().collect();
        if addresses.is_empty() {
            return Ok(HashMap::new());
        }
        let asked = addresses.iter().map(|a| a.as_bytes().to_vec()).collect();
        let stored = self.reader().get_many(asked).await?;
        if stored.len() != addresses.len() {
            return Err(invalid("the record read batch is incomplete"));
        }
        let mut out = HashMap::with_capacity(addresses.len());
        for (address, value) in addresses.into_iter().zip(stored) {
            let Some(value) = value else { continue };
            let record = reads::decode(&value)?;
            if record.is_live() {
                out.insert(address, record);
            }
        }
        Ok(out)
    }
}
