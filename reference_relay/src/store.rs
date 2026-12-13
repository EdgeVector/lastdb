//! Filesystem store for opaque log entries and content-addressed blobs.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mutation_log::{EntryHeader, SignedEntry};
use serde_json::Value;
use tokio::fs;

use crate::error::{ApiError, ApiResult};
use crate::heads::{self, Heads};
use crate::segment::StoredLogItem;

pub(crate) use relay_protocol::{error_fields, is_hex64, MAX_BATCH};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// On-disk relay state under `--data-dir`.
#[derive(Clone)]
pub(crate) struct Store {
    pub(crate) root: PathBuf,
    pub(crate) heads: Heads,
}

impl Store {
    pub(crate) async fn open(root: PathBuf) -> ApiResult<Self> {
        for sub in ["logs", "blobs", "staging"] {
            fs::create_dir_all(root.join(sub))
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        }
        let heads = Heads::scan(&root.join("logs")).await?;
        Ok(Self { root, heads })
    }

    /// The streams of one writer with their contiguous heads, sorted by device id.
    pub(crate) fn list_streams(
        &self,
        database_id: &str,
        writer_key: &str,
    ) -> Vec<relay_protocol::StreamHead> {
        self.heads.list(database_id, Some(writer_key))
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Append signed entries. Pre-validates and checks conflicts across the whole batch before
    /// writing any file so a partial batch never lands on disk.
    pub(crate) async fn append_entries(
        &self,
        database_id: &str,
        entries: &[SignedEntry],
    ) -> ApiResult<(u32, bool)> {
        if entries.is_empty() {
            return Err(ApiError::invalid(error_fields::ENTRIES));
        }
        if entries.len() > MAX_BATCH {
            return Err(ApiError::batch_too_large(error_fields::ENTRIES));
        }
        let prepared = self.prepare_batch(database_id, entries).await?;
        let mut stored = 0u32;
        let mut any_dup = false;
        for item in prepared {
            match self.commit_prepared(item).await? {
                AppendOutcome::Stored => stored += 1,
                AppendOutcome::Duplicate => {
                    stored += 1;
                    any_dup = true;
                }
            }
        }
        Ok((stored, any_dup))
    }

    async fn prepare_batch(
        &self,
        database_id: &str,
        entries: &[SignedEntry],
    ) -> ApiResult<Vec<PreparedEntry>> {
        let mut seen: HashMap<(String, String, u64), &SignedEntry> =
            HashMap::with_capacity(entries.len());
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            let meta = EntryKey::from_header(entry.header())?;
            if meta.database_id != database_id {
                return Err(ApiError::invalid(error_fields::ENTRIES_DATABASE_ID));
            }
            let hash = heads::hash_of(entry)?;
            let stream_key = (
                meta.node_key.clone(),
                meta.device_id.clone(),
                meta.writer_seq,
            );
            if let Some(prev) = seen.get(&stream_key) {
                if *prev != entry {
                    return Err(ApiError::conflict(error_fields::ENTRIES_WRITER_SEQ));
                }
                out.push(PreparedEntry::BatchDuplicate);
                continue;
            }
            seen.insert(stream_key, entry);
            let state = self.check_existing(&meta, entry, &hash).await?;
            out.push(state);
        }
        Ok(out)
    }

    async fn check_existing(
        &self,
        meta: &EntryKey,
        entry: &SignedEntry,
        hash: &str,
    ) -> ApiResult<PreparedEntry> {
        let path = self.entry_path(meta);
        match fs::read(&path).await {
            Ok(raw) => {
                let existing: StoredLogItem = serde_json::from_slice(&raw)
                    .map_err(|_| ApiError::invalid(error_fields::ENTRIES))?;
                // A segment that ends here holds the entry: a repeat, as on the LastDB Cloud relay.
                match existing {
                    StoredLogItem::Segment { .. } => Ok(PreparedEntry::BatchDuplicate),
                    StoredLogItem::Entry(existing) if existing.as_ref() == entry => {
                        Ok(PreparedEntry::DiskDuplicate {
                            meta: meta.clone(),
                            hash: hash.to_owned(),
                        })
                    }
                    StoredLogItem::Entry(_) => {
                        Err(ApiError::conflict(error_fields::ENTRIES_WRITER_SEQ))
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if self.check_floor_admission(meta, hash)? {
                    return Ok(PreparedEntry::BatchDuplicate);
                }
                // Absent at or below the contiguous head: a segment holds it. A repeat.
                let head = self
                    .heads
                    .head_seq(&meta.database_id, &meta.node_key, &meta.device_id);
                if head.is_some_and(|head| head >= meta.writer_seq) {
                    return Ok(PreparedEntry::BatchDuplicate);
                }
                let bytes = crate::segment::entry_row(entry)
                    .ok_or_else(|| ApiError::invalid(error_fields::ENTRIES))?;
                Ok(PreparedEntry::Write {
                    meta: meta.clone(),
                    hash: hash.to_owned(),
                    path,
                    bytes,
                })
            }
            Err(_) => Err(ApiError::unavailable(error_fields::DATA_DIR)),
        }
    }

    /// Returns `Ok(true)` if `meta` is at or below the stream's trimmed floor (duplicate),
    /// `Ok(false)` if above the floor, or `Err(conflict)` if at `floor` with a different hash.
    fn check_floor_admission(&self, meta: &EntryKey, hash: &str) -> ApiResult<bool> {
        let (floor, floor_hash) =
            self.heads
                .floor_info(&meta.database_id, &meta.node_key, &meta.device_id);
        if meta.writer_seq > floor {
            return Ok(false);
        }
        if meta.writer_seq == floor && floor_hash.as_deref().is_some_and(|fh| fh != hash) {
            return Err(ApiError::conflict(error_fields::ENTRIES_WRITER_SEQ));
        }
        Ok(true)
    }

    async fn commit_prepared(&self, item: PreparedEntry) -> ApiResult<AppendOutcome> {
        match item {
            PreparedEntry::BatchDuplicate => Ok(AppendOutcome::Duplicate),
            PreparedEntry::DiskDuplicate { meta, hash } => {
                self.heads.record(
                    &meta.database_id,
                    &meta.node_key,
                    &meta.device_id,
                    meta.writer_seq,
                    hash,
                );
                Ok(AppendOutcome::Duplicate)
            }
            PreparedEntry::Write {
                meta,
                hash,
                path,
                bytes,
            } => {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)
                        .await
                        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
                }
                atomic_write(&path, &bytes).await?;
                if self.check_floor_admission(&meta, &hash)? {
                    let _ = fs::remove_file(&path).await;
                    return Ok(AppendOutcome::Duplicate);
                }
                self.heads.record(
                    &meta.database_id,
                    &meta.node_key,
                    &meta.device_id,
                    meta.writer_seq,
                    hash,
                );
                Ok(AppendOutcome::Stored)
            }
        }
    }

    pub(crate) fn entry_path(&self, meta: &EntryKey) -> PathBuf {
        self.root.join(format!(
            "logs/{}/{}/{}/{}.json",
            meta.database_id, meta.node_key, meta.device_id, meta.writer_seq
        ))
    }
}

enum AppendOutcome {
    Stored,
    Duplicate,
}

enum PreparedEntry {
    BatchDuplicate,
    DiskDuplicate {
        meta: EntryKey,
        hash: String,
    },
    Write {
        meta: EntryKey,
        hash: String,
        path: PathBuf,
        bytes: Vec<u8>,
    },
}

#[derive(Clone)]
pub(crate) struct EntryKey {
    pub(crate) database_id: String,
    pub(crate) node_key: String,
    pub(crate) device_id: String,
    pub(crate) writer_seq: u64,
}

impl EntryKey {
    fn from_header(header: &EntryHeader) -> ApiResult<Self> {
        if header.writer_seq < 1 {
            return Err(ApiError::invalid(error_fields::ENTRIES_WRITER_SEQ));
        }
        Ok(Self {
            database_id: header.database_id.to_hex(),
            node_key: header.node_key.to_hex(),
            device_id: header.device_id.to_hex(),
            writer_seq: header.writer_seq,
        })
    }
}

pub(crate) fn require_hex64(s: &str, field: &str) -> ApiResult<()> {
    if is_hex64(s) {
        Ok(())
    } else {
        Err(ApiError::invalid(field))
    }
}

/// Read a non-log JSON file (blob meta, floors). Log stream items use [`StoredLogItem`].
pub(crate) async fn read_json(path: &Path) -> ApiResult<Value> {
    let bytes = fs::read(path)
        .await
        .map_err(|_| ApiError::not_found(error_fields::ENTRIES))?;
    serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid(error_fields::ENTRIES))
}

/// Read one on-disk log item (signed entry or segment marker).
pub(crate) async fn read_log_item(path: &Path) -> ApiResult<StoredLogItem> {
    let bytes = fs::read(path)
        .await
        .map_err(|_| ApiError::not_found(error_fields::ENTRIES))?;
    serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid(error_fields::ENTRIES))
}

pub(crate) async fn atomic_write(path: &Path, bytes: &[u8]) -> ApiResult<()> {
    let id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("write");
    let tmp = path.with_file_name(format!(".{name}.{id}.tmp"));
    if fs::write(&tmp, bytes).await.is_err() {
        let _ = fs::remove_file(&tmp).await;
        return Err(ApiError::unavailable(error_fields::DATA_DIR));
    }
    if fs::rename(&tmp, path).await.is_err() {
        let _ = fs::remove_file(&tmp).await;
        return Err(ApiError::unavailable(error_fields::DATA_DIR));
    }
    Ok(())
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
