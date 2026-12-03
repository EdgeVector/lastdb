//! Saved replay fields held while a `file_required` record awaits its file.

use super::{read_err, ReplayTarget, Res, SAVED_FIELDS_CTX};
use crate::storage::format::metadata::Metadata;
use lastdb_model::record_value::{InlineFile, RecordMeta};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Winning record payload held while a `file_required` record awaits its file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SavedReplayFields {
    pub(crate) fields: BTreeMap<String, Value>,
    #[serde(default, rename = "alternates", skip_serializing)]
    pub(crate) _old_alternates: lastdb_model::record_value::DroppedOnRead,
    pub(crate) writer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) meta: Option<RecordMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ordering_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) inline_file: Option<InlineFile>,
}

impl Metadata {
    pub(crate) async fn saved_replay_fields(
        &self,
        address: &str,
    ) -> Res<Option<SavedReplayFields>> {
        self.require_scope().map_err(read_err)?;
        let key = ReplayTarget::Record(address).key(SAVED_FIELDS_CTX);
        self.store
            .get(key.as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
    }

    pub(crate) async fn stage_saved_replay_fields(
        &self,
        address: &str,
        saved: Option<&SavedReplayFields>,
    ) -> Res {
        let key = ReplayTarget::Record(address).key(SAVED_FIELDS_CTX);
        let value = saved
            .map(serde_json::to_vec)
            .transpose()
            .map_err(read_err)?;
        self.stage(vec![(key, value)]).await.map_err(read_err)
    }
}
