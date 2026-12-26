//! Metadata namespace capability, local author clocks, receipts, and stream state.

mod changes;
mod files;
mod replay;
pub(in crate::storage) use replay::chain_key;
mod replay_stream;
mod signed_log;

pub(crate) use changes::ChangedKey;
pub use changes::{Change, ChangePage, CHANGES_PAGE};
pub(crate) use files::{decrypt_file_row, require_row, seal_row};
pub(in crate::storage::format) use files::{encode_files, FileChange};
pub(in crate::storage::format) use replay::saved_fields_schema_prefix;
pub use replay::{FieldMetaStamps, ReplayStamp, SchemaReplayFieldWinners};
pub(crate) use replay::{
    LocalWriteState, ReplayCreation, ReplayTarget, SavedReplayFields, SchemaReplayDrop,
    DELETE_SLOT, DROP_SLOT, FILE_SLOT, INLINE_SLOT,
};
pub use replay_stream::ReplayStreamHead;
pub use signed_log::{SIGNED_FRAME_PAGE, SIGNED_LOG_PAGE_MAX};

use super::METADATA_NAMESPACE;
use crate::schema::types::{MutationAuthorClockState, SchemaError};
use crate::storage::disk_pack::{map, native_routing, transaction, PackKvStore, PackRuntime};
use crate::storage::{error::StorageResult, KvMutation, StorageError};
use lastdb_model::portable_mutation::{Position, Stamp, StreamId, StreamProgress};
use lastdb_model::record_value::RecordValueError;
use laststore::disk_run::home::{HomeMutation, RunHome};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub(in crate::storage) const LOCAL_AUTHOR_KEY: &str = disk_format::kv::LOCAL_AUTHOR_KEY;
const MAX_LOCAL_AUTHOR_BYTES: usize = 8192;

fn schema_inv(msg: impl Into<String>) -> SchemaError {
    SchemaError::InvalidData(msg.into())
}

fn read_err(error: impl std::fmt::Display) -> SchemaError {
    SchemaError::StorageRead {
        detail: error.to_string(),
    }
}

fn invalid_author(error: impl std::fmt::Display) -> StorageError {
    StorageError::invalid(format!("portable author state: {error}"))
}

use disk_format::dto_store::LocalAuthorRow as LocalAuthor;

pub(in crate::storage) fn initial_local_author(home: uuid::Uuid) -> StorageResult<Vec<u8>> {
    let stream = StreamId::try_from(home.to_string()).map_err(invalid_author)?;
    let state = LocalAuthor {
        stream,
        progress: StreamProgress::default(),
        clock_floor_ms: None,
    };
    serde_json::to_vec(&state).map_err(invalid_author)
}

pub(in crate::storage) fn validate_local_author(bytes: Option<&[u8]>) -> StorageResult<()> {
    decode_author(bytes).map(|_| ())
}

/// Replace the uploader's device-local author before a restored snapshot is opened normally.
pub(in crate::storage) fn replace_restored_author(home: &RunHome) -> StorageResult<()> {
    let collection = native_routing::collection_for_namespace(METADATA_NAMESPACE).to_owned();
    let key = native_routing::encode(LOCAL_AUTHOR_KEY.as_bytes());
    let value = initial_local_author(uuid::Uuid::new_v4())?;
    home.commit(vec![HomeMutation::new(collection, key, Some(value))])
        .map_err(map)
}

fn decode_author(bytes: Option<&[u8]>) -> StorageResult<LocalAuthor> {
    let raw = bytes
        .filter(|b| b.len() <= MAX_LOCAL_AUTHOR_BYTES)
        .ok_or_else(|| invalid_author("local stream state missing or exceeds bound"))?;
    let state: LocalAuthor = serde_json::from_slice(raw).map_err(invalid_author)?;
    state
        .progress
        .validate()
        .map_err(invalid_author)
        .map(|()| state)
}

pub(in crate::storage::format) fn record_value_error(error: &RecordValueError) -> SchemaError {
    schema_inv(format!("the record write is refused: {error}"))
}

#[derive(Clone)]
pub(crate) struct Metadata {
    store: PackKvStore,
    runtime: Arc<PackRuntime>,
}

impl Metadata {
    pub(in crate::storage) fn new(store: PackKvStore, runtime: Arc<PackRuntime>) -> Self {
        Self { store, runtime }
    }

    /// Give a restored store its own local author stream. The installed files
    /// carry the stream of the device that took the snapshot, and two devices
    /// must never sign one stream. Snapshot positions seed this device's clock after adoption;
    /// the uploader's device-local author representation is neither parsed nor carried forward.
    pub(in crate::storage) async fn fork_restored_author(
        runtime: &Arc<PackRuntime>,
    ) -> StorageResult<()> {
        let store = runtime.open_store(METADATA_NAMESPACE);
        let value = initial_local_author(uuid::Uuid::new_v4())?;
        Self::new(store, Arc::clone(runtime))
            .stage(vec![(LOCAL_AUTHOR_KEY.to_owned(), Some(value))])
            .await
    }

    /// Remove from a restored store every device-local row of the snapshot format
    /// (`disk_format::snapshot::RowGroup::DeviceLocal`): the rows of the device that took the
    /// snapshot. The local author row is replaced by [`Self::fork_restored_author`] and the
    /// spool by `reset_accepted`, so they are not removed here. One commit per page; the reset
    /// can run again after a stop, since it only removes rows that a restorer never keeps.
    pub(in crate::storage) async fn reset_device_local(
        runtime: &Arc<PackRuntime>,
    ) -> StorageResult<()> {
        use disk_format::kv::{MAIN_NAMESPACE, RECORDS_COLLECTION, SIGNED_LOG_SHARE_HELD_PREFIX};
        use disk_format::snapshot::{RowGroup, ROW_KINDS};
        const PAGE: usize = 500;
        for kind in ROW_KINDS
            .iter()
            .filter(|kind| kind.group == RowGroup::DeviceLocal)
        {
            let namespace = match kind.collection {
                RECORDS_COLLECTION => MAIN_NAMESPACE,
                METADATA_NAMESPACE => METADATA_NAMESPACE,
                _ => continue,
            };
            let prefix = kind.prefix.concat();
            if prefix.is_empty() || prefix == LOCAL_AUTHOR_KEY {
                continue;
            }
            // Even a delete reads the old values. Held rows contain complete frames.
            let limit = if prefix.ends_with(SIGNED_LOG_SHARE_HELD_PREFIX) {
                SIGNED_FRAME_PAGE
            } else {
                PAGE
            };
            let (mut start, upper) = lastdb_model::kind_partition::exact_prefix_bounds(&prefix);
            loop {
                let metadata = Self::new(runtime.open_store(namespace), Arc::clone(runtime));
                let from = start.clone();
                let upper = upper.clone();
                let last = runtime
                    .replay_accepted(transaction::scope(Arc::clone(runtime), async move {
                        let rows = metadata
                            .store
                            .scan_range_paged(from.as_bytes(), upper.as_bytes(), limit)
                            .await?;
                        let full = rows.len() == limit;
                        let mut deletes = Vec::with_capacity(rows.len());
                        for (key, _) in rows {
                            let key = String::from_utf8(key).map_err(|_| {
                                StorageError::invalid(
                                    "a device-local row has a key that is not text",
                                )
                            })?;
                            deletes.push((key, None));
                        }
                        let last = deletes.last().map(|(key, _)| key.clone());
                        metadata.stage(deletes).await?;
                        Ok::<_, StorageError>(last.filter(|_| full))
                    }))
                    .await?;
                let Some(last) = last else {
                    break;
                };
                start = format!("{last}\0");
            }
        }
        Ok(())
    }

    /// Name the newest entry this device signed in a restored store. The installed files hold
    /// no chain row of this device, or an older one. The next captured write follows `head`.
    pub(in crate::storage) async fn continue_restored_stream(
        runtime: &Arc<PackRuntime>,
        head: &crate::storage::disk_backup::accepted::LocalEntry,
    ) -> StorageResult<()> {
        let device = runtime
            .capture_author()
            .ok_or_else(|| StorageError::invalid("captured writes have no author"))?
            .device()
            .to_owned();
        let value = serde_json::to_vec(head)
            .map_err(|error| StorageError::invalid(format!("device stream head: {error}")))?;
        let store = runtime.open_store(METADATA_NAMESPACE);
        Self::new(store, Arc::clone(runtime))
            .stage(vec![(chain_key(&device), Some(value))])
            .await
    }

    pub(crate) async fn author_clock(
        &self,
        writer: &str,
    ) -> Result<Option<MutationAuthorClockState>, SchemaError> {
        let key = super::mutation_author_clock_key(writer);
        self.store
            .get_item(&key)
            .await
            .map_err(|e| schema_inv(format!("metadata get {key}: {e}")))
    }

    pub(crate) async fn stage_author_clock(
        &self,
        writer: &str,
        state: &MutationAuthorClockState,
    ) -> Result<(), SchemaError> {
        let key = super::mutation_author_clock_key(writer);
        let bytes = serde_json::to_vec(state)
            .map_err(|e| schema_inv(format!("metadata put {key}: Serialization error: {e}")))?;
        self.stage(vec![(key.clone(), Some(bytes))])
            .await
            .map_err(|e| match e {
                StorageError::WriteResourceLimit { detail } => {
                    SchemaError::WriteResourceLimit { detail }
                }
                _ => schema_inv(format!("metadata put {key}: {e}")),
            })
    }

    /// The persisted clock floor from `LOCAL_AUTHOR_KEY`, used when seeding a
    /// restored node's author clock after adopting a snapshot.
    pub(crate) async fn local_author_clock_floor_ms(&self) -> Result<u64, SchemaError> {
        self.require_replay_scope()?;
        let state = decode_author(
            self.store
                .get(LOCAL_AUTHOR_KEY.as_bytes())
                .await
                .map_err(read_err)?
                .as_deref(),
        )
        .map_err(read_err)?;
        Ok(state
            .clock_floor_ms
            .unwrap_or(0)
            .max(state.progress.applied_through_ms.unwrap_or(0)))
    }

    /// Take an order value for a non-record log entry (grant, heads, proposal): at
    /// least `min_order` and wall clock time, without being pulled ahead by a remote
    /// member's skewed clock, while still flooring `author_clock` so later local
    /// record writes stay strictly above it.
    pub(crate) async fn stage_stream_order_ms(
        &self,
        writer: &str,
        min_order: u64,
    ) -> Result<u64, SchemaError> {
        let exhausted = || schema_inv("mutation author-clock range exhausted");
        let wall_ms = crate::platform::clock::unix_nanos() / 1_000_000;
        let order = wall_ms.max(min_order);
        if order >= crate::schema::types::author_clock::MAX_ORDERING_MS {
            return Err(exhausted());
        }
        let mut state = self.author_clock(writer).await?.unwrap_or_default();
        let order_nanos = order.checked_mul(1_000_000).ok_or_else(exhausted)?;
        if state.physical_nanos < order_nanos {
            state.physical_nanos = order_nanos;
            self.stage_author_clock(writer, &state).await?;
        }
        Ok(order)
    }

    /// Take one author time from the clock that stamps record writes, as
    /// milliseconds. A captured schema change uses it as its order value, so a
    /// schema put or drop sits above everything this device has written or
    /// seen, in a millisecond of its own.
    pub(crate) async fn stage_local_author_ms(
        &self,
        writer: &str,
        previous_order: Option<u64>,
    ) -> Result<u64, SchemaError> {
        let exhausted = || schema_inv("mutation author-clock range exhausted");
        let mut state = self.author_clock(writer).await?.unwrap_or_default();
        if let Some(prev) = previous_order {
            state.floor_above_order(prev).ok_or_else(exhausted)?;
        }
        let (first, _) = state
            .advance_local_batch_spaced(crate::platform::clock::unix_nanos(), 1)
            .ok_or_else(exhausted)?;
        self.stage_author_clock(writer, &state).await?;
        Ok(first / 1_000_000)
    }

    async fn stage_receipt(
        &self,
        key: String,
        digest: &[u8; 32],
        msg: &str,
    ) -> Result<bool, SchemaError> {
        if self.receipt_exists(&key, digest, msg).await? {
            return Ok(true);
        }
        self.stage(vec![(key, Some(digest.to_vec()))])
            .await
            .map_err(read_err)
            .map(|()| false)
    }

    async fn receipt_exists(
        &self,
        key: &str,
        digest: &[u8; 32],
        msg: &str,
    ) -> Result<bool, SchemaError> {
        self.require_replay_scope()?;
        match self.store.get(key.as_bytes()).await.map_err(read_err)? {
            Some(saved) if saved.as_slice() == digest => Ok(true),
            Some(_) => Err(SchemaError::InvalidField(msg.into())),
            None => Ok(false),
        }
    }

    pub(crate) fn require_replay_scope(&self) -> Result<(), SchemaError> {
        self.require_scope().map_err(read_err)
    }

    /// Stamp each changed record and append its entry to the changes list.
    /// The stamp's sequence is the entry's number, so one read and one staged
    /// batch serve both.
    pub(crate) async fn stage_local_stamps(
        &self,
        records: &[ChangedKey<'_>],
        imported_ms: &[Option<u64>],
        mut state: LocalAuthor,
    ) -> StorageResult<Vec<Stamp>> {
        self.require_scope()?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(invalid_author)
            .and_then(|d| u64::try_from(d.as_millis()).map_err(invalid_author))?;
        let mut stamps = Vec::with_capacity(records.len());
        for (_, &imported) in records.iter().zip(imported_ms) {
            let sequence = state
                .progress
                .applied_through
                .checked_add(1)
                .ok_or_else(|| invalid_author("local stream sequence exhausted"))?;
            let floor = state
                .clock_floor_ms
                .unwrap_or(0)
                .max(state.progress.applied_through_ms.unwrap_or(0));
            let local_ms = now_ms.max(floor);
            let time_ms = imported.unwrap_or(local_ms);
            state.progress.applied_through = sequence;
            state.progress.applied_through_ms = Some(local_ms);
            stamps.push(Stamp {
                time_ms,
                position: Position {
                    source_stream: state.stream.clone(),
                    seq: sequence,
                },
            });
        }
        let bytes = serde_json::to_vec(&state).map_err(invalid_author)?;
        if bytes.len() > MAX_LOCAL_AUTHOR_BYTES {
            return Err(invalid_author("local stream state exceeds its bound"));
        }
        let mut rows = Vec::with_capacity(records.len() * 2 + 1);
        rows.push(KvMutation::put(LOCAL_AUTHOR_KEY, bytes));
        changes::append_rows(&stamps, records, &mut rows)?;
        // The scope was checked above. The trim of the oldest entry goes without a read.
        self.store.batch_mutate(rows).await.map(|()| stamps)
    }

    fn require_scope(&self) -> StorageResult<()> {
        transaction::PendingBatch::current(&self.runtime)
            .map(|_| ())
            .ok_or_else(|| StorageError::invalid("metadata write requires native write scope"))
    }

    async fn stage(&self, entries: Vec<(String, Option<Vec<u8>>)>) -> StorageResult<()> {
        self.require_scope()?;
        if !entries.is_empty() {
            let ops = entries
                .into_iter()
                .map(|(key, value)| match value {
                    Some(bytes) => KvMutation::put(key, bytes),
                    None => KvMutation::delete(key),
                })
                .collect();
            self.store.batch_mutate(ops).await?;
        }
        Ok(())
    }
}
