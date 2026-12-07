//! Saved replay fields held while a `file_required` record awaits its file.

use super::{
    read_err, Metadata, ReplayStamp, ReplayTarget, Res, CREATED_CTX, DELETE_SLOT, FILE_SLOT,
    INLINE_SLOT, SAVED_FIELDS_CTX, STAMP_HIDES_BYTES, WINNER_SLOT,
};
use crate::schema::types::{Schema, SchemaError};
use crate::storage::disk_pack::PackRuntime;
use crate::storage::format::{METADATA_NAMESPACE, SCHEMA_RELEASE_ROWS};
use crate::storage::KvMutation;
use lastdb_model::hex::sha256_hex;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use std::collections::BTreeMap;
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

fn push_record_replay_reset(
    ops: &mut Vec<KvMutation>,
    digest: &str,
    prior_delete: Option<&ReplayStamp>,
) -> Res {
    if let Some(delete_stamp) = prior_delete {
        let bytes = serde_json::to_vec(delete_stamp).map_err(read_err)?;
        for slot in [WINNER_SLOT, FILE_SLOT, INLINE_SLOT, DELETE_SLOT] {
            ops.push(KvMutation::put(
                format!("{slot}record:{digest}"),
                bytes.clone(),
            ));
        }
        ops.push(KvMutation::delete(format!("{CREATED_CTX}record:{digest}")));
    } else {
        for slot in [
            WINNER_SLOT,
            FILE_SLOT,
            INLINE_SLOT,
            DELETE_SLOT,
            CREATED_CTX,
        ] {
            ops.push(KvMutation::delete(format!("{slot}record:{digest}")));
        }
    }
    Ok(())
}

fn is_saved_compatible(target: &Schema, saved_val: Option<&[u8]>) -> bool {
    let Some(bytes) = saved_val else {
        return true;
    };
    serde_json::from_slice::<SavedReplayFields>(bytes)
        .is_ok_and(|saved| Metadata::record_fields_compatible(target, &saved.fields))
}

/// Winning record payload held while a `file_required` record awaits its file.
pub(crate) use disk_format::dto_store_replay::SavedReplayFieldsRow as SavedReplayFields;

impl Metadata {
    /// True when every field name and value in `fields` is declared in and
    /// type-compatible with `schema`.
    #[must_use]
    pub(crate) fn record_fields_compatible(
        schema: &Schema,
        fields: &BTreeMap<String, serde_json::Value>,
    ) -> bool {
        fields.iter().all(|(field, value)| {
            schema_types::DeclarativeSchemaDefinition::validate_field_name(field).is_ok()
                && schema.fields.iter().flatten().any(|f| f == field)
                && schema.get_field_type(field).validate(value).is_ok()
        })
    }

    /// Clear replay metadata for a pruned incompatible record, restoring
    /// `prior_delete` when a valid post-floor delete tombstone preceded it.
    pub(crate) async fn reset_incompatible_record_replay(
        &self,
        address: &str,
        prior_delete: Option<&ReplayStamp>,
    ) -> Res {
        self.require_scope().map_err(read_err)?;
        let digest = sha256_hex(address);
        let mut ops = Vec::with_capacity(7);
        push_record_replay_reset(&mut ops, &digest, prior_delete)?;
        ops.push(KvMutation::delete(format!(
            "{SAVED_FIELDS_CTX}record:{digest}"
        )));
        if let Some(index_key) = saved_fields_schema_key(address) {
            ops.push(KvMutation::delete(index_key));
        }
        self.store.batch_mutate(ops).await.map_err(read_err)
    }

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

    /// Read-only scan returning record-address digests of post-floor deferred
    /// `SavedReplayFields` entries whose fields are incompatible with `target`.
    pub(crate) async fn incompatible_saved_replay_digests(
        &self,
        schema_name: &str,
        index_keys: Vec<Vec<u8>>,
        floor: &ReplayStamp,
        target: &Schema,
    ) -> Res<Vec<String>> {
        if index_keys.is_empty() {
            return Ok(Vec::new());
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
        let saved_rows = self.store.get_many(saved_keys).await.map_err(read_err)?;
        let winner_rows = self.store.get_many(winner_keys).await.map_err(read_err)?;
        if saved_rows.len() != index_keys.len() || winner_rows.len() != index_keys.len() {
            return Err(SchemaError::InvalidData(
                "saved replay floor read batch is incomplete".into(),
            ));
        }
        let mut incompatible = Vec::new();
        for ((digest, saved_val), winner_val) in
            digests.into_iter().zip(saved_rows).zip(winner_rows)
        {
            let winner = winner_val
                .map(|bytes| serde_json::from_slice::<ReplayStamp>(&bytes).map_err(read_err))
                .transpose()?;
            let Some(w) = winner.as_ref().filter(|w| *w > floor) else {
                continue;
            };
            if !is_saved_compatible(target, saved_val.as_deref())
                || self.has_older_post_floor_subslot(&digest, floor, w).await?
            {
                incompatible.push(digest);
            }
        }
        Ok(incompatible)
    }

    /// Delete a page of `signed-replay-fields:schema:<space>:<digest>` entries whose
    /// record winner stamp is absent or at or below `floor`, plus any post-floor
    /// saved fields incompatible with `target` (or carrying older post-floor subslots
    /// with a replacement in `has_recovered`) that are not in `skip_incompatible`.
    /// Returns `(cleared_incompatible, deferred_incompatible)` digests.
    pub(crate) async fn clear_saved_replay_at_floor(
        &self,
        schema_name: &str,
        index_keys: Vec<Vec<u8>>,
        floor: &ReplayStamp,
        target: Option<&Schema>,
        (skip_incompatible, has_recovered): (
            &std::collections::BTreeSet<String>,
            &std::collections::BTreeSet<String>,
        ),
    ) -> Res<(Vec<String>, Vec<String>)> {
        if index_keys.is_empty() {
            return Ok((Vec::new(), Vec::new()));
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
        let mut cleared_incompatible = Vec::new();
        let mut deferred_incompatible = Vec::new();
        for (((index_key, digest), (saved_key, saved_val)), winner_val) in index_keys
            .into_iter()
            .zip(digests)
            .zip(saved_keys.into_iter().zip(saved_rows))
            .zip(winner_rows)
        {
            let winner = winner_val
                .map(|bytes| serde_json::from_slice::<ReplayStamp>(&bytes).map_err(read_err))
                .transpose()?;
            if let Some(w) = winner.as_ref().filter(|w| *w > floor) {
                let compat =
                    target.is_none_or(|schema| is_saved_compatible(schema, saved_val.as_deref()));
                let subslot_dirty = compat
                    && target.is_some()
                    && has_recovered.contains(&digest)
                    && self.has_older_post_floor_subslot(&digest, floor, w).await?;
                if compat && !subslot_dirty {
                    continue;
                }
                if skip_incompatible.contains(&digest) {
                    deferred_incompatible.push(digest);
                    continue;
                }
                ops.push(KvMutation::trim(index_key, 0));
                if let Some(bytes) = saved_val {
                    ops.push(KvMutation::trim(saved_key, bytes.len() as u64));
                }
                let prior_delete = self
                    .store
                    .get(format!("{DELETE_SLOT}record:{digest}").as_bytes())
                    .await
                    .map_err(read_err)?
                    .map(|bytes| serde_json::from_slice::<ReplayStamp>(&bytes).map_err(read_err))
                    .transpose()?
                    .filter(|stamp| stamp > floor);
                push_record_replay_reset(&mut ops, &digest, prior_delete.as_ref())?;
                cleared_incompatible.push(digest);
                continue;
            }
            ops.push(KvMutation::trim(index_key, 0));
            if let Some(bytes) = saved_val {
                ops.push(KvMutation::trim(saved_key, bytes.len() as u64));
            }
            ops.push(KvMutation::delete(format!("{CREATED_CTX}record:{digest}")));
        }
        if !ops.is_empty() {
            self.store.batch_mutate(ops).await.map_err(read_err)?;
        }
        Ok((cleared_incompatible, deferred_incompatible))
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
