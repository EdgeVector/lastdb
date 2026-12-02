//! Optional relay log on a dedicated LastDB node. The normal relay still uses its filesystem log.

mod restore;
mod spill;

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use lastdb_app_client::{Client, Key, Read, Record, RecordsPage, Write, Written};
use serde_json::{json, Value};
use tokio::task;

use crate::error::{ApiError, ApiResult};
use crate::heads::FloorFile;
use crate::store::LogStream;

const SCHEMA: &str = "relay-spike/LogItem";
const INLINE_BYTES: usize = 40 * 1024;

#[derive(Clone)]
pub(crate) struct LastdbLog {
    client: Client,
    spill: PathBuf,
    write_uncertain: Arc<AtomicBool>,
    _lock: Arc<File>,
}

impl LastdbLog {
    pub(crate) async fn open(socket: &Path, root: &Path) -> ApiResult<Self> {
        let parent = socket.parent().ok_or_else(storage_error)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(parent.join("reference-relay.lock"))
            .map_err(|_| storage_error())?;
        lock.try_lock().map_err(|_| storage_error())?;
        let spill = root.join("large-log-items");
        tokio::fs::create_dir_all(&spill)
            .await
            .map_err(|_| storage_error())?;
        Ok(Self {
            client: Client::at(socket, "reference-relay").with_timeout(Duration::from_secs(10)),
            spill,
            write_uncertain: Arc::new(AtomicBool::new(false)),
            _lock: Arc::new(lock),
        })
    }

    // An uncertain commit may have changed the state from which the in-memory heads were
    // derived. Stop serving this log until the relay reopens it and rebuilds those heads.
    pub(crate) fn check(&self) -> ApiResult<()> {
        if self.write_uncertain.load(Ordering::Acquire) {
            return Err(storage_error());
        }
        Ok(())
    }

    pub(crate) async fn item(&self, stream: LogStream<'_>, seq: u64) -> ApiResult<Option<Vec<u8>>> {
        match self.record(stream, seq).await? {
            Some(row) => self.decode(&row.record).await.map(Some),
            None => Ok(None),
        }
    }

    async fn record(&self, stream: LogStream<'_>, seq: u64) -> ApiResult<Option<Record>> {
        self.page(Read::key(SCHEMA, key(stream, seq)))
            .await
            .map(|page| page.records.into_iter().next())
    }

    pub(crate) async fn put(&self, stream: LogStream<'_>, seq: u64, bytes: &[u8]) -> ApiResult<()> {
        let value = self.row_value(bytes).await?;
        self.write(vec![Write::create(SCHEMA, key(stream, seq), value)])
            .await
    }

    async fn row_value(&self, bytes: &[u8]) -> ApiResult<Value> {
        if bytes.len() <= INLINE_BYTES {
            Ok(json!({ "value": STANDARD.encode(bytes) }))
        } else {
            let digest = spill::persist(&self.spill, bytes).await?;
            Ok(json!({ "file_sha256": digest }))
        }
    }

    pub(crate) async fn seqs(
        &self,
        stream: LogStream<'_>,
        min: u64,
        max: u64,
    ) -> ApiResult<Vec<u64>> {
        if min > max {
            return Ok(Vec::new());
        }
        // Fixed-width decimal makes the LastDB text range sort in writer-sequence order.
        // ':' sorts just after the digits, so it includes the maximum u64 as well.
        let range = range(stream, min, max, 64);
        let mut cursor = None;
        let mut seqs = Vec::new();
        loop {
            let page = self
                .page(with_cursor(range.clone(), cursor.as_deref()))
                .await?;
            for row in page.records {
                seqs.push(sequence(&row.key)?);
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(seqs),
            }
        }
    }

    /// LastDB commits the new floor and all named deletes together. Existing relay locks
    /// serialize append, trim and blob-drop for this single-process backend.
    pub(crate) async fn trim(
        &self,
        stream: LogStream<'_>,
        floor: &FloorFile,
        seqs: &[u64],
        grants: &[(String, Vec<u8>)],
    ) -> ApiResult<()> {
        let floor_key = key(stream, 0);
        let mut reads = vec![Read::key(SCHEMA, floor_key.clone())];
        reads.extend(seqs.iter().map(|seq| Read::key(SCHEMA, key(stream, *seq))));
        let mut rows = self.read(reads).await?.into_iter();
        let previous = rows
            .next()
            .ok_or_else(storage_error)?
            .records
            .into_iter()
            .next();
        let bytes = serde_json::to_vec(floor).map_err(|_| storage_error())?;
        let floor_record = json!({ "value": STANDARD.encode(bytes) });
        let mut writes = vec![match previous {
            Some(row) => Write::replace(SCHEMA, floor_key, floor_record, &row.revision),
            None => Write::create(SCHEMA, floor_key, floor_record),
        }];
        for page in rows {
            let row = page.records.into_iter().next().ok_or_else(storage_error)?;
            writes.push(Write::delete(SCHEMA, row.key, &row.revision));
        }
        for (hash, bytes) in grants {
            let value = self.row_value(bytes).await?;
            writes.push(Write::create(
                SCHEMA,
                grant_key(stream.database, hash),
                value,
            ));
        }
        self.write(writes).await
    }

    pub(crate) async fn read_contiguous(
        &self,
        stream: LogStream<'_>,
        seq: &mut u64,
        limit: usize,
    ) -> ApiResult<Vec<Value>> {
        let mut rows = Vec::new();
        let range = range(stream, *seq, u64::MAX, limit as u32);
        let mut cursor = None;
        loop {
            let page = self
                .page(with_cursor(range.clone(), cursor.as_deref()))
                .await?;
            for row in page.records {
                let key = sequence(&row.key)?;
                let bytes = self.decode(&row.record).await?;
                let item: Value = serde_json::from_slice(&bytes).map_err(|_| storage_error())?;
                let (first, last) = crate::segment::covers(key, &item)?;
                if first > *seq {
                    return Ok(rows);
                }
                rows.push(item);
                *seq = last.checked_add(1).ok_or_else(storage_error)?;
                if rows.len() == limit {
                    return Ok(rows);
                }
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(rows),
            }
        }
    }

    pub(crate) async fn remove_spill(&self, digest: &str) {
        spill::remove(&self.spill, digest).await;
    }

    async fn decode(&self, row: &Value) -> ApiResult<Vec<u8>> {
        if let Some(value) = row.get("value").and_then(Value::as_str) {
            STANDARD.decode(value).map_err(|_| storage_error())
        } else {
            let digest = row
                .get("file_sha256")
                .and_then(Value::as_str)
                .ok_or_else(storage_error)?;
            spill::read(&self.spill, digest).await
        }
    }

    async fn page(&self, read: Read) -> ApiResult<RecordsPage> {
        self.read(vec![read]).await?.pop().ok_or_else(storage_error)
    }

    async fn read(&self, reads: Vec<Read>) -> ApiResult<Vec<RecordsPage>> {
        self.check()?;
        let client = self.client.clone();
        task::spawn_blocking(move || {
            client
                .read(&reads)
                .map_err(|_| storage_error())?
                .into_iter()
                .map(|answer| answer.into_records().map_err(|_| storage_error()))
                .collect()
        })
        .await
        .map_err(|_| storage_error())?
    }

    async fn write(&self, writes: Vec<Write>) -> ApiResult<()> {
        self.check()?;
        let client = self.client.clone();
        let uncertainty = Arc::clone(&self.write_uncertain);
        task::spawn_blocking(move || match client.write(&writes, None) {
            Ok(Written::Applied { revisions }) if revisions.len() == writes.len() => Ok(()),
            Err(lastdb_app_client::Error::Api(error)) if error.is_busy() => Err(storage_error()),
            _ => {
                uncertainty.store(true, Ordering::Release);
                Err(storage_error())
            }
        })
        .await
        .map_err(|_| storage_error())?
    }
}

fn storage_error() -> ApiError {
    ApiError::unavailable("provider.lastdb")
}

fn with_cursor(read: Read, cursor: Option<&str>) -> Read {
    match cursor {
        Some(cursor) => read.cursor(cursor),
        None => read,
    }
}

fn hash(stream: LogStream<'_>) -> String {
    format!("{}:{}:{}", stream.database, stream.writer, stream.device)
}

fn position(seq: u64) -> String {
    format!("{seq:020}")
}

fn sequence(key: &Key) -> ApiResult<u64> {
    key.range
        .as_deref()
        .and_then(|s| s.parse().ok())
        .ok_or_else(storage_error)
}

fn key(stream: LogStream<'_>, seq: u64) -> Key {
    Key::hash_range(&hash(stream), &position(seq))
}

fn range(stream: LogStream<'_>, min: u64, max: u64, limit: u32) -> Read {
    Read::range(
        SCHEMA,
        json!({ "hash": hash(stream), "start": position(min), "end": format!("{}:", position(max)) }),
    )
    .limit(limit)
}

fn grant_key(database: &str, hash: &str) -> Key {
    Key::hash_range(&format!("grant:{database}"), hash)
}

pub(crate) fn spilled_digest(bytes: &[u8]) -> Option<String> {
    (bytes.len() > INLINE_BYTES).then(|| spill::digest(bytes))
}
