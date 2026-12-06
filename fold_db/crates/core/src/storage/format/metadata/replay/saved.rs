//! Saved replay fields held while a `file_required` record awaits its file.

use super::{
    read_err, Metadata, ReplayStamp, ReplayTarget, Res, CREATED_CTX, SAVED_FIELDS_CTX,
    STAMP_HIDES_BYTES, WINNER_SLOT,
};
use crate::schema::types::SchemaError;
use crate::storage::disk_pack::PackRuntime;
use crate::storage::format::{METADATA_NAMESPACE, SCHEMA_RELEASE_ROWS};
use crate::storage::KvMutation;
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use std::sync::Arc;

const SAVED_FIELDS_SCHEMA_PREFIX: &str = disk_format::kv::REPLAY_FIELDS_SCHEMA_PREFIX;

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

fn saved_index_digests(schema_name: &str, index_keys: &[Vec<u8>]) -> Res<Vec<String>> {
    if index_keys.len() > SCHEMA_RELEASE_ROWS {
        return Err(SchemaError::InvalidData(
            "schema saved replay release exceeds its row bound".into(),
        ));
    }
    let prefix = saved_fields_schema_prefix(schema_name);
    let mut digests = Vec::with_capacity(index_keys.len());
    for key in index_keys {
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
    }
    Ok(digests)
}

/// Winning record payload held while a `file_required` record awaits its file.
pub(crate) use disk_format::dto_store_replay::SavedReplayFieldsRow as SavedReplayFields;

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

    /// Delete a page of `signed-replay-fields:schema:<space>:<digest>` entries whose
    /// record winner stamp is absent or at or below `floor`, or whose deferred fields
    /// are incompatible with `target`, preserving valid writes strictly above `floor`.
    pub(crate) async fn clear_saved_replay_at_floor(
        &self,
        schema_name: &str,
        index_keys: Vec<Vec<u8>>,
        floor: &ReplayStamp,
        target: Option<&crate::schema::types::Schema>,
    ) -> Res {
        if index_keys.is_empty() {
            return Ok(());
        }
        self.require_scope().map_err(read_err)?;
        let digests = saved_index_digests(schema_name, &index_keys)?;
        let saved_keys: Vec<Vec<u8>> = digests
            .iter()
            .map(|digest| format!("{SAVED_FIELDS_CTX}record:{digest}").into_bytes())
            .collect();
        let winner_keys: Vec<Vec<u8>> = digests
            .iter()
            .map(|digest| format!("{WINNER_SLOT}record:{digest}").into_bytes())
            .collect();
        let saved_rows = self
            .store
            .get_many(saved_keys.clone())
            .await
            .map_err(read_err)?;
        let winner_rows = self.store.get_many(winner_keys).await.map_err(read_err)?;
        if saved_rows.len() != index_keys.len() || winner_rows.len() != index_keys.len() {
            return Err(SchemaError::InvalidData(
                "saved replay floor read batch is incomplete".into(),
            ));
        }
        let mut ops = Vec::new();
        for (((index_key, digest), (saved_key, saved_val)), winner_val) in index_keys
            .into_iter()
            .zip(digests)
            .zip(saved_keys.into_iter().zip(saved_rows))
            .zip(winner_rows)
        {
            let winner = winner_val
                .map(|bytes| serde_json::from_slice::<ReplayStamp>(&bytes).map_err(read_err))
                .transpose()?;
            let below_floor = !winner.as_ref().is_some_and(|w| w > floor);
            let incompatible = !below_floor
                && target
                    .is_some_and(|schema| saved_val_incompatible(saved_val.as_deref(), schema));
            if !below_floor && !incompatible {
                continue;
            }
            ops.push(KvMutation::trim(index_key, 0));
            if let Some(bytes) = saved_val {
                ops.push(KvMutation::trim(saved_key, bytes.len() as u64));
            }
            if incompatible {
                for slot in [
                    WINNER_SLOT,
                    super::FILE_SLOT,
                    super::INLINE_SLOT,
                    super::DELETE_SLOT,
                    CREATED_CTX,
                ] {
                    let hides = if matches!(slot, WINNER_SLOT | CREATED_CTX) {
                        STAMP_HIDES_BYTES
                    } else {
                        0
                    };
                    ops.push(KvMutation::trim(format!("{slot}record:{digest}"), hides));
                }
            } else {
                ops.push(KvMutation::delete(format!("{CREATED_CTX}record:{digest}")));
            }
        }
        if ops.is_empty() {
            return Ok(());
        }
        self.store.batch_mutate(ops).await.map_err(read_err)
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
        let store = runtime.open_store(METADATA_NAMESPACE);
        let meta = Self::new(store, Arc::clone(runtime));
        meta.require_scope().map_err(read_err)?;
        let digests = saved_index_digests(schema_name, &index_keys)?;
        let saved_keys: Vec<Vec<u8>> = digests
            .iter()
            .map(|digest| format!("{SAVED_FIELDS_CTX}record:{digest}").into_bytes())
            .collect();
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
                let hides = if matches!(slot, WINNER_SLOT | CREATED_CTX) {
                    STAMP_HIDES_BYTES
                } else {
                    0
                };
                ops.push(KvMutation::trim(format!("{slot}record:{digest}"), hides));
            }
        }
        meta.store.batch_mutate(ops).await.map_err(read_err)
    }
}

fn saved_val_incompatible(bytes: Option<&[u8]>, schema: &crate::schema::types::Schema) -> bool {
    let Some(bytes) = bytes else {
        return false;
    };
    let Ok(saved) = serde_json::from_slice::<SavedReplayFields>(bytes) else {
        return true;
    };
    saved.fields.iter().any(|(field, value)| {
        !schema.fields.iter().flatten().any(|f| f == field)
            || schema.get_field_type(field).validate(value).is_err()
    })
}
