//! Schema row release and delete audit ledger scans.

use super::{invalid, RecordDeleteLedgerEntry, RecordStore};
use crate::schema::types::{Schema, SchemaError};
use crate::storage::format::records::{
    alternate_release_family, release_families, ReleaseFamily, ReleaseKind,
};
use crate::storage::range_walk::RangeWalk;
use lastdb_model::kind_partition::exact_prefix_bounds;

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct SchemaRelease {
    pub(crate) records: u64,
    pub(crate) alternates: u64,
}

impl RecordStore {
    pub async fn list_record_delete_ledger(
        &self,
        limit: usize,
    ) -> Result<Vec<RecordDeleteLedgerEntry>, SchemaError> {
        let prefix =
            lastdb_model::kind_partition::anchored(crate::storage::format::DELETE_AUDIT_FAMILY, "");
        let (start, end) = exact_prefix_bounds(&prefix);
        let target = if limit > 0 { limit.min(10_000) } else { 10_000 };
        let (mut cursor, mut out) = (start.into_bytes(), Vec::new());
        while out.len() < target && cursor.as_slice() < end.as_bytes() {
            let ask = (target - out.len()).min(crate::storage::format::SCHEMA_RELEASE_ROWS);
            let rows = self
                .reader()
                .scan_range_paged(&cursor, end.as_bytes(), ask)
                .await
                .map_err(|e| invalid(format!("delete ledger scan: {e}")))?;
            if rows.is_empty() {
                break;
            }
            let full = rows.len() == ask;
            let mut next = rows.last().expect("non-empty page").0.clone();
            next.push(0);
            for (k, v) in rows {
                let entry = serde_json::from_slice(&v).map_err(|e| {
                    invalid(format!(
                        "delete ledger row {} is unreadable: {e}",
                        String::from_utf8_lossy(&k)
                    ))
                })?;
                out.push(entry);
            }
            if !full {
                break;
            }
            cursor = next;
        }
        Ok(out)
    }

    pub(crate) async fn release_schema_rows(
        &self,
        schema: &Schema,
    ) -> Result<SchemaRelease, SchemaError> {
        let mut out = SchemaRelease::default();
        let replay_slots = self
            .format
            .active_record_replay_slots(schema.file_required)
            .await?;
        let mut families: Vec<ReleaseFamily> = release_families(schema)?;
        for work in self.key_work_rows().await? {
            if work.schema == schema.name {
                let extra = alternate_release_family(&work.id);
                if families.iter().all(|f| f.prefix() != extra.prefix()) {
                    families.push(extra);
                }
            }
        }
        for family in families {
            let (start, end) = exact_prefix_bounds(family.prefix());
            let mut walk = RangeWalk::new(
                start.as_bytes(),
                end.as_bytes(),
                crate::storage::format::SCHEMA_RELEASE_ROWS,
            );
            let mut count = 0;
            while !walk.done() {
                let rows = self.walk_step(&mut walk).await?;
                if !rows.is_empty() {
                    let keys = rows.into_iter().map(|(k, _)| k).collect();
                    count += self
                        .in_write_scope(self.format.release_schema_batch(
                            keys,
                            &family,
                            &replay_slots,
                        ))
                        .await?;
                }
            }
            match family.kind() {
                ReleaseKind::Records => out.records += count,
                ReleaseKind::Alternates => out.alternates += count,
                ReleaseKind::AppliedDeletes | ReleaseKind::InlineFiles => {}
            }
        }
        if schema.file_required {
            self.release_saved_replay_rows(&schema.name, &replay_slots)
                .await?;
        }
        self.clear_schema_key_work(&schema.name).await?;
        Ok(out)
    }

    async fn release_saved_replay_rows(
        &self,
        schema_name: &str,
        replay_slots: &[&'static str],
    ) -> Result<(), SchemaError> {
        let prefix = self.format.saved_replay_prefix(schema_name);
        let (start, end) = exact_prefix_bounds(&prefix);
        let store = self.format.metadata_reader();
        let mut walk = RangeWalk::new(
            start.as_bytes(),
            end.as_bytes(),
            crate::storage::format::SCHEMA_RELEASE_ROWS,
        );
        while !walk.done() {
            let rows = self.walk_store_step(&store, &mut walk).await?;
            if !rows.is_empty() {
                let keys = rows.into_iter().map(|(k, _)| k).collect();
                self.in_write_scope(self.format.release_schema_saved_replay_batch(
                    schema_name,
                    keys,
                    replay_slots,
                ))
                .await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn walk_step(
        &self,
        walk: &mut RangeWalk,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, SchemaError> {
        self.walk_store_step(self.reader(), walk).await
    }

    pub(crate) async fn walk_store_step(
        &self,
        store: &crate::storage::format::read::ReadStore,
        walk: &mut RangeWalk,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, SchemaError> {
        loop {
            let Some((start, end, asked)) = walk.request() else {
                return Ok(Vec::new());
            };
            match store
                .scan_range_yielding(&start, &end, asked, 0)
                .await
                .map_err(SchemaError::from)
            {
                Ok(scan) => {
                    walk.finish_yield(scan.rows.len(), scan.resume.as_deref());
                    return Ok(scan.rows);
                }
                Err(SchemaError::ReadResourceLimit { .. }) if walk.read_too_big() => {}
                Err(error) => return Err(error),
            }
        }
    }
}
