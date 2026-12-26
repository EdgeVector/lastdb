//! Record domain store: codecs, warm-set reads, accepted staging, and file sealing.

mod alternates;
mod key_fills;
mod key_work;
mod reads;
mod walk;

pub use alternates::AlternateIndexReport;
pub use key_fills::{KeyFillState, KeyFills};
pub(crate) use reads::KeyedRecord;
pub(crate) use walk::RangeWalk;

use crate::error::FoldDbError;
use crate::schema::types::{
    field::FilterUtils, key_comparison::KeyComparisonContext, FileWrite, KeyValue, Mutation,
    Schema, SchemaError,
};
use crate::storage::disk_backup::accepted::LocalEntry;
use crate::storage::disk_pack::{
    record_warm::WarmRecordRead, transaction, PackReadScope, PackRuntime,
};
use crate::storage::format::{
    metadata::ReplayStamp,
    read::ReadStore,
    records::{self as format, RecordAddress, RecordFormat},
};
use lastdb_model::{
    field_key_codec::FieldKeyCodec,
    record_space::{record_hash_prefix, record_space_uuid},
    record_value::{FileMarker, StoredRecord},
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub(crate) use format::RecordChange;
pub use format::RecordDeleteLedgerEntry;

pub(crate) type ColdSpanSlot = (Arc<WarmRecordRead>, usize, usize);

#[derive(Clone, Copy)]
pub(crate) enum RecordBound<'a> {
    All,
    Prefix(&'a str),
    Between(&'a str, &'a str),
}

pub(crate) struct RecordSpan {
    pub(super) hash: String,
    pub(super) codec: FieldKeyCodec,
    pub(super) base: String,
    pub(super) start: String,
    pub(super) end: String,
}

pub(crate) struct SpanKey {
    pub(crate) range: String,
    pub(crate) key: KeyValue,
    pub(crate) record: Arc<StoredRecord>,
    pub(crate) cold: Option<ColdSpanSlot>,
}

pub(crate) struct SpanPage {
    pub(crate) keys: Vec<SpanKey>,
    pub(crate) next: Option<String>,
}

impl RecordSpan {
    pub(crate) fn storage_range<'a>(&self, physical: &'a str) -> &'a str {
        physical.get(self.base.len()..).unwrap_or_default()
    }
}

#[derive(Clone)]
pub struct RecordStore {
    main_store: ReadStore,
    pub(crate) format: Arc<RecordFormat>,
    pub(super) runtime: Arc<PackRuntime>,
    pub(super) node_key: zeroize::Zeroizing<[u8; 32]>,
    /// The alternate keys this store is filling from its records.
    pub(super) fills: Arc<KeyFills>,
}

impl RecordStore {
    pub(crate) fn new(format: RecordFormat, node_key: zeroize::Zeroizing<[u8; 32]>) -> Self {
        Self {
            main_store: format.reader(),
            runtime: format.runtime(),
            format: Arc::new(format),
            node_key,
            fills: Arc::default(),
        }
    }

    pub fn key_comparison_context(
        &self,
        schema: &Schema,
    ) -> Result<Arc<KeyComparisonContext>, SchemaError> {
        if let Some(active) = KeyComparisonContext::current_for_schema(schema) {
            return Ok(active);
        }
        Ok(Arc::new(KeyComparisonContext::for_schema(schema)?))
    }

    pub(crate) fn primary_codec(&self, schema: &Schema) -> Result<FieldKeyCodec, SchemaError> {
        let p = schema
            .require_record_keys()?
            .primary
            .range_profile()
            .map_err(invalid)?;
        Ok(crate::storage::format::field_key_codec(
            &self.node_key,
            &record_space_uuid(&schema.name),
            p,
        ))
    }

    pub(crate) fn reader(&self) -> &ReadStore {
        &self.main_store
    }

    pub(crate) fn in_write_scope<'a, T: Send + 'a>(
        &'a self,
        work: impl Future<Output = Result<T, SchemaError>> + Send + 'a,
    ) -> Pin<Box<dyn Future<Output = Result<T, SchemaError>> + Send + 'a>> {
        Box::pin(transaction::scope(self.runtime.clone(), work))
    }

    pub(super) async fn record_read_scope<T>(
        &self,
        future: impl Future<Output = Result<T, SchemaError>>,
    ) -> Result<T, SchemaError> {
        PackReadScope::for_runtime(&self.runtime)
            .await?
            .run_result(future)
            .await
    }

    pub(crate) fn record_span(
        &self,
        schema: &Schema,
        hash: &str,
        bound: RecordBound<'_>,
        from_range: Option<&str>,
    ) -> Result<Option<RecordSpan>, SchemaError> {
        let space = record_space_uuid(&schema.name);
        let codec = self.primary_codec(schema)?;
        let base = record_hash_prefix(&space, &codec.storage_hash(&space, hash).map_err(invalid)?);
        let stored = |r: &str| {
            codec
                .storage_range(r)
                .map(|s| format!("{base}{s}"))
                .map_err(invalid)
        };
        let (mut start, end) = match bound {
            RecordBound::All => (base.clone(), FilterUtils::create_prefix_end(&base)?),
            RecordBound::Prefix(prefix) => {
                codec.require_text_range_prefix().map_err(invalid)?;
                let s = stored(prefix)?;
                let e = FilterUtils::create_prefix_end(&s)?;
                (s, e)
            }
            RecordBound::Between(s, e) => (stored(s)?, stored(e)?),
        };
        if let Some(from) = from_range.and_then(|r| stored(r).ok()) {
            start = start.max(from);
        }
        Ok((start < end).then(|| RecordSpan {
            hash: hash.to_owned(),
            codec,
            base,
            start,
            end,
        }))
    }

    pub(crate) fn record_key(
        &self,
        schema: &Schema,
        key: &KeyValue,
    ) -> Result<String, SchemaError> {
        self.record_address(schema, key)
            .map(RecordAddress::into_string)
    }

    pub(crate) fn record_address(
        &self,
        schema: &Schema,
        key: &KeyValue,
    ) -> Result<RecordAddress, SchemaError> {
        RecordAddress::new(
            &self.primary_codec(schema)?,
            &record_space_uuid(&schema.name),
            key,
        )
    }

    pub(crate) async fn read_records<K: AsRef<str> + Sync>(
        &self,
        keys: &[K],
    ) -> Result<Vec<Option<Arc<StoredRecord>>>, SchemaError> {
        self.record_read_scope(Box::pin(async move {
            let mut warm = self
                .runtime
                .warm_records(keys)
                .map_err(|e| invalid(format!("read records: {e}")))?;
            let mut out = match &mut warm {
                Some(r) => r.take_found(),
                None => vec![None; keys.len()],
            };
            let misses: Vec<usize> = (0..keys.len()).filter(|&at| out[at].is_none()).collect();
            let mut admitted = Vec::new();
            for chunk in misses.chunks(10_000) {
                let req = chunk
                    .iter()
                    .map(|&at| keys[at].as_ref().as_bytes().to_vec())
                    .collect();
                let rows = self
                    .main_store
                    .get_many(req)
                    .await
                    .map_err(|e| invalid(format!("read records: {e}")))?;
                if rows.len() != chunk.len() {
                    return Err(invalid("the record read batch is incomplete"));
                }
                for (&at, row) in chunk.iter().zip(rows) {
                    let Some(bytes) = row else { continue };
                    let record = Arc::new(reads::decode(&bytes)?);
                    if warm.is_some() {
                        admitted.push((at, Arc::clone(&record), bytes.len()));
                    }
                    out[at] = Some(record);
                }
            }
            if let Some(read) = &warm {
                self.runtime.admit_read_records(read, admitted);
            }
            Ok(out)
        }))
        .await
    }

    pub(crate) fn admit_span_records(&self, cold: Vec<(ColdSpanSlot, Arc<StoredRecord>)>) {
        let mut iter = cold.into_iter().peekable();
        while let Some(((warm, slot, bytes), record)) = iter.next() {
            let mut batch = vec![(slot, record, bytes)];
            while let Some(((next_warm, _, _), _)) = iter.peek() {
                if !Arc::ptr_eq(&warm, next_warm) {
                    break;
                }
                let ((_, next_slot, next_bytes), next_record) = iter.next().expect("peeked");
                batch.push((next_slot, next_record, next_bytes));
            }
            self.runtime.admit_read_records(&warm, batch);
        }
    }

    /// Sign the mutations as the entries after `previous` and stage them for the
    /// spool. Returns the last entry, or `None` when the store captures nothing.
    pub(crate) async fn stage_accepted_mutations(
        &self,
        mutations: &[Mutation],
        previous: Option<LocalEntry>,
    ) -> Result<Option<LocalEntry>, SchemaError> {
        let format = &self.format;
        let signed = crate::storage::disk_backup::accepted::stage_records(
            &self.runtime,
            format.content_key(),
            |reference| {
                format
                    .admit_local(reference)
                    .map(std::path::Path::to_path_buf)
            },
            mutations,
            previous,
        )
        .await?;
        Ok(signed)
    }

    pub fn seal_record_file(
        &self,
        plaintext: &[u8],
        name: Option<String>,
        media_type: Option<String>,
    ) -> Result<FileWrite, FoldDbError> {
        self.format.seal_record_file(plaintext, name, media_type)
    }

    pub fn seal_chunk_plain(&self, plain: &[u8]) -> Result<(String, Vec<u8>), FoldDbError> {
        self.format.seal_chunk_plain(plain)
    }

    pub fn install_chunked_rows(
        &self,
        marker: FileMarker,
        map: lastdb_model::record_value::FileChunks,
        rows: Vec<Vec<u8>>,
    ) -> Result<FileWrite, FoldDbError> {
        self.format.install_chunked_rows(marker, map, rows)
    }

    /// Prepare a file slot for a verified incoming entry. The caller must
    /// persist the authenticated download reference before applying the entry.
    /// Only the matching replay can install the marker without local bytes.
    pub fn defer_replay_file(
        &self,
        marker: &FileMarker,
        stamp: &ReplayStamp,
    ) -> Result<FileWrite, SchemaError> {
        let valid_id =
            |id: &str| id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let max = disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES;
        if !marker.has_valid_hash()
            || marker.size_bytes > max
            || stamp.seq == 0
            || !valid_id(&stamp.signer)
            || !valid_id(&stamp.stream)
        {
            return Err(invalid(
                "invalid deferred attachment marker or replay position",
            ));
        }
        Ok(self.format.defer_replay_file(marker, stamp))
    }

    pub async fn reference_local_file(
        &self,
        path: &std::path::Path,
        name: Option<String>,
        media_type: Option<String>,
    ) -> Result<FileWrite, FoldDbError> {
        self.format
            .reference_local_file(path, name, media_type)
            .await
    }
}

pub(super) fn invalid(error: impl std::fmt::Display) -> SchemaError {
    SchemaError::InvalidData(error.to_string())
}
