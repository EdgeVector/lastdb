//! The `created` row of a record and the compatible declaration history of a schema epoch.

use super::{
    read_err, ReplayStamp, ReplayTarget, Res, CREATED_CTX, DELETE_SLOT, FILE_SLOT, INLINE_SLOT,
    SAVED_FIELDS_CTX, WINNER_SLOT,
};
use crate::db_operations::record_store::RangeWalk;
use crate::schema::types::SchemaError;
use crate::storage::format::metadata::Metadata;
use crate::storage::StorageError;
use lastdb_model::hex::sha256_hex;
use lastdb_model::kind_partition::exact_prefix_bounds;
use std::collections::BTreeSet;

/// The first write of a record's current live epoch: the lowest stamp of a write
/// above the record's newest delete, and the writer that the record names as its
/// creator. Every node that holds the same entries holds the same row, whatever
/// the order in which they arrived.
pub(crate) use disk_format::dto_store_replay::ReplayCreationRow as ReplayCreation;

const SCHEMA_DECL_PAGE_ROWS: usize = 256;

fn schema_decl_prefix(schema: &str) -> String {
    format!("{CREATED_CTX}schema-decl:{}:", sha256_hex(schema))
}

fn schema_decl_key(schema: &str, stamp: &ReplayStamp) -> String {
    let stream_hash = sha256_hex(&format!("{}\0{}", stamp.writer_key, stamp.writer_device));
    format!(
        "{}{:016x}:{:016x}:{stream_hash}",
        schema_decl_prefix(schema),
        stamp.ordering_ms,
        stamp.writer_seq
    )
}

impl Metadata {
    pub(crate) async fn replay_creation(&self, address: &str) -> Res<Option<ReplayCreation>> {
        self.require_scope().map_err(read_err)?;
        let key = ReplayTarget::Record(address).key(CREATED_CTX);
        self.store
            .get(key.as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
    }

    pub(crate) async fn stage_replay_creation(
        &self,
        address: &str,
        creation: Option<&ReplayCreation>,
    ) -> Res {
        let key = ReplayTarget::Record(address).key(CREATED_CTX);
        let value = creation
            .map(serde_json::to_vec)
            .transpose()
            .map_err(read_err)?;
        self.stage(vec![(key, value)]).await.map_err(read_err)
    }

    /// True when `digest` carries a `file-winner`, `inline-winner`, or `created`
    /// row strictly above `floor` and strictly older than `winner`.
    pub(crate) async fn has_older_post_floor_subslot(
        &self,
        digest: &str,
        floor: &ReplayStamp,
        winner: &ReplayStamp,
    ) -> Res<bool> {
        self.require_scope().map_err(read_err)?;
        let keys = vec![
            format!("{FILE_SLOT}record:{digest}").into_bytes(),
            format!("{INLINE_SLOT}record:{digest}").into_bytes(),
            format!("{CREATED_CTX}record:{digest}").into_bytes(),
        ];
        let rows = self.store.get_many(keys).await.map_err(read_err)?;
        if rows.len() != 3 {
            return Err(SchemaError::InvalidData(
                "incomplete record replay subslot read".into(),
            ));
        }
        for bytes in rows.iter().take(2).flatten() {
            let stamp: ReplayStamp = serde_json::from_slice(bytes).map_err(read_err)?;
            if &stamp > floor && &stamp < winner {
                return Ok(true);
            }
        }
        if let Some(bytes) = &rows[2] {
            let created: ReplayCreation = serde_json::from_slice(bytes).map_err(read_err)?;
            if &created.stamp > floor && &created.stamp < winner {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Clear `file-winner`, `inline-winner`, and `delete-winner` rows on `address`
    /// whose stamp sits at or below `ceiling` before replaying recovered window entries.
    pub(crate) async fn clear_subslots_at_or_below(
        &self,
        address: &str,
        ceiling: &ReplayStamp,
    ) -> Res {
        self.require_scope().map_err(read_err)?;
        let target = ReplayTarget::Record(address);
        let keys = [
            target.key(FILE_SLOT),
            target.key(INLINE_SLOT),
            target.key(DELETE_SLOT),
        ];
        let raw_keys: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        let rows = self.store.get_many(raw_keys).await.map_err(read_err)?;
        let mut staged = Vec::new();
        for (key, value) in keys.into_iter().zip(rows) {
            let Some(bytes) = value else {
                continue;
            };
            let stamp: ReplayStamp = serde_json::from_slice(&bytes).map_err(read_err)?;
            if &stamp <= ceiling {
                staged.push((key, None));
            }
        }
        if staged.is_empty() {
            return Ok(());
        }
        self.stage(staged).await.map_err(read_err)
    }

    /// Stage a batch of replay stamps, creation rows, and saved-fields clears in one write.
    pub(crate) async fn stage_replay_batch<'a>(
        &self,
        stamps: impl IntoIterator<Item = (ReplayTarget<'a>, Option<&'static str>, &'a ReplayStamp)>,
        creations: impl IntoIterator<Item = (&'a str, Option<ReplayCreation>)>,
        clear_saved_fields: impl IntoIterator<Item = &'a str>,
    ) -> Res {
        let mut staged = Vec::new();
        for (target, slot, stamp) in stamps {
            let bytes = serde_json::to_vec(stamp).map_err(read_err)?;
            staged.push((target.key(slot.unwrap_or(WINNER_SLOT)), Some(bytes)));
        }
        for (address, creation) in creations {
            let key = ReplayTarget::Record(address).key(CREATED_CTX);
            let value = creation
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(read_err)?;
            staged.push((key, value));
        }
        for address in clear_saved_fields {
            staged.push((ReplayTarget::Record(address).key(SAVED_FIELDS_CTX), None));
            if let Some(index_key) = super::saved::saved_fields_schema_key(address) {
                staged.push((index_key, None));
            }
        }
        if staged.is_empty() {
            return Ok(());
        }
        self.stage(staged).await.map_err(read_err)
    }

    /// First declaration stamp of `schema`'s current live epoch, stored at
    /// `signed-replay-created:schema:<sha256(schema)>`.
    pub(crate) async fn replay_schema_epoch(&self, schema: &str) -> Res<Option<ReplayStamp>> {
        self.require_scope().map_err(read_err)?;
        let key = ReplayTarget::Schema(schema).key(CREATED_CTX);
        let row: Option<ReplayCreation> = self
            .store
            .get(key.as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()?;
        Ok(row.map(|creation| creation.stamp))
    }

    /// Stage or clear the first declaration stamp of `schema`'s current live epoch.
    pub(crate) async fn stage_replay_schema_epoch(
        &self,
        schema: &str,
        stamp: Option<&ReplayStamp>,
    ) -> Res {
        let key = ReplayTarget::Schema(schema).key(CREATED_CTX);
        let value = stamp
            .map(|stamp| {
                serde_json::to_vec(&ReplayCreation {
                    stamp: stamp.clone(),
                    created_by: None,
                })
            })
            .transpose()
            .map_err(read_err)?;
        self.stage(vec![(key, value)]).await.map_err(read_err)
    }

    async fn scan_schema_decl_rows(&self, schema: &str) -> Res<Vec<(String, ReplayStamp)>> {
        self.require_scope().map_err(read_err)?;
        let (start, end) = exact_prefix_bounds(&schema_decl_prefix(schema));
        let mut walk = RangeWalk::new(start.as_bytes(), end.as_bytes(), SCHEMA_DECL_PAGE_ROWS);
        let mut out = Vec::new();
        while let Some((s, e, asked)) = walk.request() {
            let scan = match self.store.scan_range_yielding(&s, &e, asked, 1).await {
                Ok(scan) => scan,
                Err(StorageError::ReadResourceLimit { .. }) if walk.read_too_big() => continue,
                Err(error) => return Err(read_err(error)),
            };
            let count = scan.rows.len();
            for (k, v) in scan.rows {
                let key = String::from_utf8(k)
                    .map_err(|err| SchemaError::InvalidData(err.to_string()))?;
                let row: ReplayCreation = serde_json::from_slice(&v).map_err(read_err)?;
                out.push((key, row.stamp));
            }
            walk.finish_yield(count, scan.resume.as_deref());
        }
        Ok(out)
    }

    /// All persisted compatible declaration stamps of `schema`'s current live epoch.
    pub(crate) async fn replay_schema_declarations(
        &self,
        schema: &str,
    ) -> Res<BTreeSet<ReplayStamp>> {
        let rows = self.scan_schema_decl_rows(schema).await?;
        Ok(rows.into_iter().map(|(_, stamp)| stamp).collect())
    }

    /// Persist compatible declaration stamps for `schema` and prune any rows at or below `cutoff`.
    pub(crate) async fn stage_replay_schema_declarations<'a>(
        &self,
        schema: &str,
        add: impl IntoIterator<Item = &'a ReplayStamp>,
        cutoff: Option<&ReplayStamp>,
    ) -> Res {
        let mut staged = Vec::new();
        if let Some(fence) = cutoff {
            for (key, held) in self.scan_schema_decl_rows(schema).await? {
                if &held <= fence {
                    staged.push((key, None));
                }
            }
        }
        for stamp in add {
            if cutoff.is_some_and(|fence| stamp <= fence) {
                continue;
            }
            let bytes = serde_json::to_vec(&ReplayCreation {
                stamp: stamp.clone(),
                created_by: None,
            })
            .map_err(read_err)?;
            staged.push((schema_decl_key(schema, stamp), Some(bytes)));
        }
        if staged.is_empty() {
            return Ok(());
        }
        self.stage(staged).await.map_err(read_err)
    }

    /// Remove all persisted declaration stamps for `schema` on drop.
    pub(crate) async fn clear_replay_schema_declarations(&self, schema: &str) -> Res {
        let rows = self.scan_schema_decl_rows(schema).await?;
        if rows.is_empty() {
            return Ok(());
        }
        let staged = rows.into_iter().map(|(key, _)| (key, None)).collect();
        self.stage(staged).await.map_err(read_err)
    }
}

impl super::SchemaReplayFieldWinners {
    /// All recorded field, metadata, and purpose stamps strictly above `floor`.
    #[must_use]
    pub fn stamps_above(&self, floor: &ReplayStamp) -> BTreeSet<ReplayStamp> {
        let meta_stamps = self.meta.values().flat_map(|entry| {
            [
                entry.version.as_ref(),
                entry.declaration.as_ref(),
                entry.classification.as_ref(),
                entry.interest_category.as_ref(),
                entry.field_type.as_ref(),
                entry.description.as_ref(),
            ]
            .into_iter()
            .flatten()
        });
        self.fields
            .values()
            .chain(self.purpose.iter())
            .chain(meta_stamps)
            .filter(|stamp| *stamp > floor)
            .cloned()
            .collect()
    }
}
