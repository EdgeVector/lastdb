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
}
