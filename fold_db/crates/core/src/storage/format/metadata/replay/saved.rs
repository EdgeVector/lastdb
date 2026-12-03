//! Saved replay fields held while a `file_required` record awaits its file.

use super::{
    read_err, Metadata, ReplayTarget, Res, CREATED_CTX, SAVED_FIELDS_CTX, STAMP_HIDES_BYTES,
};
use crate::schema::types::SchemaError;
use crate::storage::disk_pack::PackRuntime;
use crate::storage::format::{METADATA_NAMESPACE, SCHEMA_RELEASE_ROWS};
use crate::storage::KvMutation;
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use lastdb_model::record_value::{InlineFile, RecordMeta};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

const SAVED_FIELDS_SCHEMA_PREFIX: &str = "signed-replay-fields:schema:";

pub(in crate::storage::format) fn saved_fields_schema_prefix(schema_name: &str) -> String {
    format!(
        "{SAVED_FIELDS_SCHEMA_PREFIX}{}:",
        record_space_uuid(schema_name)
    )
}

pub(super) fn saved_fields_schema_key(address: &str) -> Option<String> {
    let space = address
        .strip_prefix(RECORD_PREFIX)?
        .split(':')
        .next()
        .filter(|s| !s.is_empty())?;
    Some(format!(
        "{SAVED_FIELDS_SCHEMA_PREFIX}{space}:{}",
        sha256_hex(address)
    ))
}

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
        let mut staged = vec![(key, value)];
        if let Some(index_key) = saved_fields_schema_key(address) {
            staged.push((index_key, saved.map(|_| Vec::new())));
        }
        self.stage(staged).await.map_err(read_err)
    }

    /// Delete a page of `signed-replay-fields:schema:<space>:<digest>` index rows
    /// along with their `signed-replay-fields:record:<digest>` payloads and active
    /// record replay stamps when dropping a `file_required` schema.
    pub(in crate::storage::format) async fn clear_released_saved_replay(
        runtime: &Arc<PackRuntime>,
        schema_name: &str,
        index_keys: Vec<Vec<u8>>,
        slots: &[&'static str],
    ) -> Res {
        if index_keys.is_empty() {
            return Ok(());
        }
        if index_keys.len() > SCHEMA_RELEASE_ROWS {
            return Err(SchemaError::InvalidData(
                "schema saved replay release exceeds its row bound".into(),
            ));
        }
        let store = runtime.open_store(METADATA_NAMESPACE);
        let meta = Self::new(store, Arc::clone(runtime));
        meta.require_scope().map_err(read_err)?;
        let prefix = saved_fields_schema_prefix(schema_name);
        let mut digests = Vec::with_capacity(index_keys.len());
        let mut saved_keys = Vec::with_capacity(index_keys.len());
        for key in &index_keys {
            let text = std::str::from_utf8(key)
                .map_err(|e| SchemaError::InvalidData(format!("bad saved replay key: {e}")))?;
            let Some(digest) = text
                .strip_prefix(&prefix)
                .filter(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit()))
            else {
                return Err(SchemaError::InvalidData(
                    "saved replay index key has a different owner or format".into(),
                ));
            };
            digests.push(digest.to_owned());
            saved_keys
                .push(format!("signed-replay-{SAVED_FIELDS_CTX}:record:{digest}").into_bytes());
        }
        let stored = meta
            .store
            .get_many(saved_keys.clone())
            .await
            .map_err(read_err)?;
        if stored.len() != index_keys.len() {
            return Err(SchemaError::InvalidData(
                "saved replay release read batch is incomplete".into(),
            ));
        }
        let mut ops = Vec::with_capacity(index_keys.len() * (slots.len() + 2));
        for ((index_key, digest), (saved_key, value)) in index_keys
            .into_iter()
            .zip(digests)
            .zip(saved_keys.into_iter().zip(stored))
        {
            ops.push(KvMutation::trim(index_key, 0));
            if let Some(bytes) = value {
                ops.push(KvMutation::trim(saved_key, bytes.len() as u64));
            }
            for &slot in slots {
                if slot == SAVED_FIELDS_CTX {
                    continue;
                }
                let hides = if matches!(slot, "winner" | CREATED_CTX) {
                    STAMP_HIDES_BYTES
                } else {
                    0
                };
                ops.push(KvMutation::trim(
                    format!("signed-replay-{slot}:record:{digest}"),
                    hides,
                ));
            }
        }
        meta.store.batch_mutate(ops).await.map_err(read_err)
    }
}
