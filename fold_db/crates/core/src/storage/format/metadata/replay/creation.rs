//! The `created` row of a record: the first write since its last delete.

use super::{read_err, ReplayStamp, ReplayTarget, Res, CREATED_CTX};
use crate::storage::format::metadata::Metadata;
use serde::{Deserialize, Serialize};

/// The first write of a record's current live epoch: the lowest stamp of a write
/// above the record's newest delete, and the writer that the record names as its
/// creator. Every node that holds the same entries holds the same row, whatever
/// the order in which they arrived.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReplayCreation {
    pub(crate) stamp: ReplayStamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_by: Option<String>,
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
}
