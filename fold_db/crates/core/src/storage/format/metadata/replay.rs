//! Durable state for the signed database log and replay ordering.
//!
//! Each record has up to three stamp rows: `winner` is the stamp of the newest
//! write of its fields, `file-winner` of the newest write that set or cleared
//! its file, and `inline-winner` the same for its inline file. A delete is the
//! newest write of all three. Two more rows name the record's creator:
//! `delete-winner` is the stamp of its newest delete, and `created` holds the
//! lowest stamp of a write above that delete and the writer of that write. A
//! schema has `winner` for its newest put or drop and `drop-winner` for its
//! newest drop.
//!
//! A local write gets its stamp in the transaction that commits it, so every
//! row is final from the commit on. An entry of another device is compared
//! with these rows when it arrives, in any order.

use super::{read_err, Metadata};
use crate::schema::types::SchemaError;
use crate::storage::disk_backup::accepted::LocalEntry;
use crate::storage::disk_pack::{transaction, PackRuntime};
use crate::storage::{KvMutation, StorageError};
use disk_format::kv as dk;
use lastdb_model::hex::{hex_decode_array, hex_lower, sha256_hex};
use lastdb_model::kind_partition::exact_prefix_bounds;
use std::sync::Arc;

type Res<T = ()> = Result<T, SchemaError>;

/// The order of one entry of the signed log among all entries, independent of
/// the order in which entries arrive.
pub use disk_format::dto_store_replay::ReplayStampRow as ReplayStamp;

#[derive(Clone, Copy)]
pub(crate) enum ReplayTarget<'a> {
    Record(&'a str),
    Schema(&'a str),
}

/// The parts of a record or schema that carry a stamp of their own.
pub(super) const WINNER_SLOT: &str = dk::REPLAY_WINNER_PREFIX;
pub(crate) const FILE_SLOT: &str = dk::REPLAY_FILE_WINNER_PREFIX;
pub(crate) const INLINE_SLOT: &str = dk::REPLAY_INLINE_WINNER_PREFIX;
pub(crate) const DROP_SLOT: &str = dk::REPLAY_DROP_WINNER_PREFIX;
pub(crate) const DELETE_SLOT: &str = dk::REPLAY_DELETE_WINNER_PREFIX;
const DROP_CTX: &str = dk::REPLAY_DROP_PREFIX;
const SAVED_FIELDS_CTX: &str = dk::REPLAY_FIELDS_PREFIX;
const CREATED_CTX: &str = dk::REPLAY_CREATED_PREFIX;
const STAMP_HIDES_BYTES: u64 = 160;

mod creation;
mod saved;
mod schema_fence;
mod schema_fields;
pub(crate) use creation::ReplayCreation;
pub(in crate::storage::format) use saved::saved_fields_schema_prefix;
pub(crate) use saved::SavedReplayFields;
pub(crate) use schema_fence::SchemaReplayDrop;
pub use schema_fields::{FieldMetaStamps, SchemaReplayFieldWinners};

impl ReplayTarget<'_> {
    fn key(self, prefix: &str) -> String {
        let (kind, addr) = match self {
            Self::Record(addr) => ("record", addr),
            Self::Schema(name) => ("schema", name),
        };
        format!("{prefix}{kind}:{}", sha256_hex(addr))
    }
}

/// The row that holds the newest entry of the stream one device signs.
pub(in crate::storage) fn chain_key(device: &str) -> String {
    format!("{}{device}", dk::REPLAY_CHAIN_PREFIX)
}

/// The node key of this store as the stamps name it: lowercase hex of the
/// public key that `writer` holds in base64.
fn writer_hex(writer: &str) -> Res<String> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(writer)
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .map(hex_lower)
        .ok_or_else(|| SchemaError::InvalidData("the node writer id is not a public key".into()))
}

impl Metadata {
    pub(crate) async fn stage_replay_receipt(&self, id: &[u8; 32], dig: &[u8; 32]) -> Res<bool> {
        let key = format!("{}{}", dk::REPLAY_RECEIPT_PREFIX, hex_lower(id));
        self.stage_receipt(key, dig, "signed replay ID reused")
            .await
    }

    pub(crate) async fn replay_receipt_exists(&self, id: &[u8; 32], dig: &[u8; 32]) -> Res<bool> {
        let key = format!("{}{}", dk::REPLAY_RECEIPT_PREFIX, hex_lower(id));
        self.receipt_exists(&key, dig, "signed replay ID reused")
            .await
    }

    pub(crate) async fn guard_schema_drop(
        &self,
        name: &str,
        replay: Option<&SchemaReplayDrop<'_>>,
        stage: bool,
    ) -> Res<bool> {
        self.require_replay_scope()?;
        let key = ReplayTarget::Schema(name).key(DROP_CTX);
        let live = self.store.get(key.as_bytes()).await.map_err(read_err)?;
        let Some(replay) = replay else {
            return live.is_none().then_some(true).ok_or_else(schema_busy);
        };
        if self.replay_receipt_exists(replay.id, replay.digest).await? {
            return Ok(false);
        }
        let intent = format!("{}:{}", hex_lower(replay.id), hex_lower(replay.digest));
        match live {
            Some(bytes) if bytes.as_slice() == intent.as_bytes() => return Ok(true),
            Some(_) => return Err(schema_busy()),
            None if !stage => return Err(schema_busy()),
            None => {}
        }
        if self
            .replay_winner(ReplayTarget::Schema(name))
            .await?
            .is_some_and(|held| &held >= replay.stamp)
        {
            return Ok(false);
        }
        self.accept_replay(ReplayTarget::Schema(name), replay.stamp)
            .await?;
        self.accept_replay_schema_fence(name, replay.fence_stamp)
            .await?;
        self.accept_replay_drop_schema(name, replay.stamp).await?;
        self.stage_replay_schema_epoch(name, None).await?;
        self.stage(vec![(key, Some(intent.into_bytes()))])
            .await
            .map_err(read_err)
            .map(|()| true)
    }

    pub(crate) async fn pending_schema_drop_intent(
        &self,
        name: &str,
    ) -> Res<Option<([u8; 32], [u8; 32])>> {
        self.require_scope().map_err(read_err)?;
        let key = ReplayTarget::Schema(name).key(DROP_CTX);
        let Some(bytes) = self.store.get(key.as_bytes()).await.map_err(read_err)? else {
            return Ok(None);
        };
        let bad = || SchemaError::InvalidData("corrupt schema drop intent".into());
        let (id_hex, dig_hex) = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|text| text.split_once(':'))
            .ok_or_else(bad)?;
        let id = hex_decode_array::<32>(id_hex).ok_or_else(bad)?;
        let digest = hex_decode_array::<32>(dig_hex).ok_or_else(bad)?;
        Ok(Some((id, digest)))
    }

    pub(crate) async fn finish_schema_drop(
        &self,
        name: &str,
        id: &[u8; 32],
        digest: &[u8; 32],
    ) -> Res {
        self.stage_replay_receipt(id, digest).await?;
        self.stage(vec![(ReplayTarget::Schema(name).key(DROP_CTX), None)])
            .await
            .map_err(read_err)
    }

    /// The device whose stream the captured writes of this store are signed into.
    fn capture_device(&self) -> Res<&str> {
        let Some(author) = self.runtime.capture_author() else {
            return Err(SchemaError::InvalidData(
                "captured writes have no author".into(),
            ));
        };
        Ok(author.device())
    }

    /// The entry of this device's stream that the next captured write follows.
    /// `None` at the start of the stream. `writer` is the node key in base64.
    pub(crate) async fn local_replay_head(&self, writer: &str) -> Res<Option<LocalEntry>> {
        self.require_replay_scope()?;
        let device = self.capture_device()?;
        let held = self
            .store
            .get(chain_key(device).as_bytes())
            .await
            .map_err(read_err)?;
        if let Some(bytes) = held {
            return serde_json::from_slice(&bytes).map(Some).map_err(read_err);
        }
        let spool = self.runtime.accepted_status();
        let stream = format!("{}:{device}", writer_hex(writer)?);
        match self.replay_stream_head(&stream).await? {
            Some(sent) if sent.seq == spool.head && spool.acked == spool.head => {
                Ok(Some(LocalEntry {
                    seq: sent.seq,
                    hash: sent.hash,
                    order: sent.order,
                }))
            }
            // No entry of this device's stream is in this home: the stream starts here. A spool
            // that holds a position then came with the files of another device's snapshot, and
            // the restore empties it before this device captures a write. (A spool of this
            // device's own writes is committed with its chain row, so it is never in this arm.)
            None => Ok(None),
            Some(_) => Err(SchemaError::Blocked(
                "the spool holds writes that an older build made and did not send, and this \
                 build cannot send them; start the build that made them, wait until it has \
                 sent them, then start this build"
                    .into(),
            )),
        }
    }

    /// Refuse a home whose spool holds writes that an older build left unsigned.
    pub(crate) async fn require_signed_spool(&self, writer: &str) -> Result<(), String> {
        let head = transaction::scope(Arc::clone(&self.runtime), self.local_replay_head(writer));
        match head.await {
            Ok(_) => Ok(()),
            Err(SchemaError::Blocked(why)) => Err(why),
            Err(other) => Err(other.to_string()),
        }
    }

    /// Record the newest entry of this device's stream, in the commit that made it.
    pub(crate) async fn stage_local_replay_head(&self, head: &LocalEntry) -> Res {
        let device = self.capture_device()?;
        let bytes = serde_json::to_vec(head).map_err(read_err)?;
        self.stage(vec![(chain_key(device), Some(bytes))])
            .await
            .map_err(read_err)
    }

    /// The stamp of a local write. A captured write names its device stream and
    /// sequence (`seq > 0`); a local write before cloud capture uses `"local"`
    /// (or the registered capture device) and `seq = 0`, without writing `chain_key`.
    pub(crate) fn local_replay_stamp(
        &self,
        writer: &str,
        seq: u64,
        order: u64,
    ) -> Res<ReplayStamp> {
        let writer_device = if seq == 0 {
            self.runtime
                .capture_author()
                .map_or("local", |author| author.device())
        } else {
            self.capture_device()?
        };
        Ok(ReplayStamp {
            ordering_ms: order,
            writer_key: writer_hex(writer)?,
            writer_device: writer_device.to_owned(),
            writer_seq: seq,
            extra: disk_format::dto_store::UnknownMembers::new(),
        })
    }

    /// Write stamp rows without reading them first. `rows` holds a target, the
    /// slot (`None` for the winner row) and the stamp.
    pub(crate) async fn stage_replay_stamps<'a>(
        &self,
        rows: impl IntoIterator<Item = (ReplayTarget<'a>, Option<&'static str>, &'a ReplayStamp)>,
    ) -> Res {
        let mut staged = Vec::new();
        for (target, slot, stamp) in rows {
            let bytes = serde_json::to_vec(stamp).map_err(read_err)?;
            staged.push((target.key(slot.unwrap_or(WINNER_SLOT)), Some(bytes)));
        }
        self.stage(staged).await.map_err(read_err)
    }

    pub(crate) async fn accept_replay(
        &self,
        target: ReplayTarget<'_>,
        stamp: &ReplayStamp,
    ) -> Res<bool> {
        self.accept_replay_slot(target, WINNER_SLOT, stamp).await
    }

    pub(crate) async fn accept_replay_drop_schema(
        &self,
        schema: &str,
        stamp: &ReplayStamp,
    ) -> Res<bool> {
        self.accept_replay_slot(ReplayTarget::Schema(schema), DROP_SLOT, stamp)
            .await
    }

    pub(crate) async fn replay_drop_winner(&self, schema: &str) -> Res<Option<ReplayStamp>> {
        self.replay_slot_winner(ReplayTarget::Schema(schema), DROP_SLOT)
            .await
    }

    pub(crate) async fn accept_replay_slot(
        &self,
        target: ReplayTarget<'_>,
        slot: &str,
        stamp: &ReplayStamp,
    ) -> Res<bool> {
        if self
            .replay_slot_winner(target, slot)
            .await?
            .is_some_and(|prev| prev >= *stamp)
        {
            return Ok(false);
        }
        let bytes = serde_json::to_vec(stamp).map_err(read_err)?;
        self.stage(vec![(target.key(slot), Some(bytes))])
            .await
            .map_err(read_err)
            .map(|()| true)
    }

    pub(crate) async fn replay_winner(&self, target: ReplayTarget<'_>) -> Res<Option<ReplayStamp>> {
        self.replay_slot_winner(target, WINNER_SLOT).await
    }

    pub(crate) async fn replay_slot_winner(
        &self,
        target: ReplayTarget<'_>,
        slot: &str,
    ) -> Res<Option<ReplayStamp>> {
        self.require_scope().map_err(read_err)?;
        self.store
            .get(target.key(slot).as_bytes())
            .await
            .map_err(read_err)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(read_err))
            .transpose()
    }

    /// Record replay slots that currently hold at least one row in this store.
    /// Probing once after a schema is blocked skips absent optional slots across
    /// every release batch of that schema.
    pub(in crate::storage::format) async fn active_record_replay_slots(
        runtime: &Arc<PackRuntime>,
        file_required: bool,
    ) -> Res<Vec<&'static str>> {
        let store = runtime.open_store(super::METADATA_NAMESPACE);
        let mut candidates = vec![WINNER_SLOT, FILE_SLOT, INLINE_SLOT, DELETE_SLOT];
        candidates.push(CREATED_CTX);
        if file_required {
            candidates.push(SAVED_FIELDS_CTX);
        }
        let mut active = Vec::with_capacity(candidates.len());
        for slot in candidates {
            let (start, end) = exact_prefix_bounds(&format!("{slot}record:"));
            match store
                .scan_range_yielding(start.as_bytes(), end.as_bytes(), 1, 1)
                .await
            {
                Ok(scan) if scan.rows.is_empty() && scan.resume.is_none() => {}
                Ok(_) | Err(StorageError::ReadResourceLimit { .. }) => active.push(slot),
                Err(error) => return Err(read_err(error)),
            }
        }
        Ok(active)
    }

    pub(in crate::storage::format) async fn clear_released_record_replay(
        runtime: &Arc<PackRuntime>,
        record_keys: &[String],
        slots: &[&'static str],
    ) -> Res {
        if record_keys.is_empty() || slots.is_empty() {
            return Ok(());
        }
        let store = runtime.open_store(super::METADATA_NAMESPACE);
        let meta = Self::new(store, Arc::clone(runtime));
        meta.require_scope().map_err(read_err)?;
        let mut ops = Vec::with_capacity(record_keys.len() * (slots.len() + 1));
        for addr in record_keys {
            let digest = sha256_hex(addr);
            for &slot in slots {
                let hides = if matches!(slot, WINNER_SLOT | CREATED_CTX) {
                    STAMP_HIDES_BYTES
                } else {
                    0
                };
                ops.push(KvMutation::trim(format!("{slot}record:{digest}"), hides));
                if slot == SAVED_FIELDS_CTX {
                    if let Some(index_key) = saved::saved_fields_schema_key(addr) {
                        ops.push(KvMutation::trim(index_key, 0));
                    }
                }
            }
        }
        meta.store.batch_mutate(ops).await.map_err(read_err)
    }
}

fn schema_busy() -> SchemaError {
    SchemaError::Blocked("schema removal awaits its current replay".into())
}
