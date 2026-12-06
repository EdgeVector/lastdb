//! The `created` row of a record: the first write since its last delete.

use super::{read_err, ReplayStamp, ReplayTarget, Res, CREATED_CTX, SAVED_FIELDS_CTX, WINNER_SLOT};
use crate::storage::format::metadata::Metadata;

/// The first write of a record's current live epoch: the lowest stamp of a write
/// above the record's newest delete, and the writer that the record names as its
/// creator. Every node that holds the same entries holds the same row, whatever
/// the order in which they arrived.
pub(crate) use disk_format::dto_store_replay::ReplayCreationRow as ReplayCreation;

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

    /// Remove every replay stamp, creation, and saved-fields row for `address` in
    /// the current write scope so an incompatible record pruned during schema
    /// reconciliation leaves no stale stamps behind.
    pub(crate) async fn clear_record_replay(&self, address: &str) -> Res {
        self.require_scope().map_err(read_err)?;
        let digest = lastdb_model::hex::sha256_hex(address);
        let mut ops = Vec::with_capacity(7);
        for slot in [
            WINNER_SLOT,
            super::FILE_SLOT,
            super::INLINE_SLOT,
            super::DELETE_SLOT,
            CREATED_CTX,
            SAVED_FIELDS_CTX,
        ] {
            let hides = if matches!(slot, WINNER_SLOT | CREATED_CTX) {
                super::STAMP_HIDES_BYTES
            } else {
                0
            };
            ops.push(crate::storage::KvMutation::trim(
                format!("{slot}record:{digest}"),
                hides,
            ));
        }
        if let Some(index_key) = super::saved::saved_fields_schema_key(address) {
            ops.push(crate::storage::KvMutation::trim(index_key, 0));
        }
        self.store.batch_mutate(ops).await.map_err(read_err)
    }
}
