//! Log item storage shared by the filesystem relay and the optional LastDB backend.

use std::io::ErrorKind;
use std::path::PathBuf;

use serde_json::Value;
use tokio::fs;

use crate::error::{ApiError, ApiResult};
use crate::lastdb_log::LastdbLog;
use crate::store::{atomic_write, Store};

#[derive(Clone, Copy)]
pub(crate) struct LogStream<'a> {
    pub(crate) database: &'a str,
    pub(crate) writer: &'a str,
    pub(crate) device: &'a str,
}

impl Store {
    pub(crate) fn stream_dir(&self, stream: LogStream<'_>) -> PathBuf {
        self.root
            .join("logs")
            .join(stream.database)
            .join(stream.writer)
            .join(stream.device)
    }

    pub(crate) fn check_log(&self) -> ApiResult<()> {
        self.lastdb.as_ref().map_or(Ok(()), LastdbLog::check)
    }

    pub(crate) async fn read_item(
        &self,
        stream: LogStream<'_>,
        seq: u64,
    ) -> ApiResult<Option<Vec<u8>>> {
        if let Some(log) = &self.lastdb {
            return log.item(stream, seq).await;
        }
        match fs::read(self.stream_dir(stream).join(format!("{seq}.json"))).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(_) => Err(ApiError::invalid("data_dir")),
        }
    }

    pub(crate) async fn item(&self, stream: LogStream<'_>, seq: u64) -> ApiResult<Value> {
        let bytes = self
            .read_item(stream, seq)
            .await?
            .ok_or_else(|| ApiError::not_found("entries"))?;
        serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid("entries"))
    }

    pub(crate) async fn put_item(
        &self,
        stream: LogStream<'_>,
        seq: u64,
        bytes: &[u8],
    ) -> ApiResult<()> {
        if let Some(log) = &self.lastdb {
            return log.put(stream, seq, bytes).await;
        }
        let dir = self.stream_dir(stream);
        fs::create_dir_all(&dir)
            .await
            .map_err(|_| ApiError::invalid("data_dir"))?;
        atomic_write(&dir.join(format!("{seq}.json")), bytes).await
    }

    pub(crate) async fn item_seqs(
        &self,
        stream: LogStream<'_>,
        min: u64,
        max: u64,
    ) -> ApiResult<Vec<u64>> {
        if let Some(log) = &self.lastdb {
            return log.seqs(stream, min, max).await;
        }
        let dir = self.stream_dir(stream);
        let mut found = Vec::new();
        let mut files = match fs::read_dir(dir).await {
            Ok(files) => files,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(found),
            Err(_) => return Err(ApiError::invalid("data_dir")),
        };
        while let Some(file) = files
            .next_entry()
            .await
            .map_err(|_| ApiError::invalid("data_dir"))?
        {
            let seq = file
                .file_name()
                .to_str()
                .and_then(|name| name.strip_suffix(".json"))
                .and_then(|name| name.parse::<u64>().ok());
            if let Some(seq) = seq.filter(|s| *s >= min && *s <= max) {
                found.push(seq);
            }
        }
        found.sort_unstable();
        Ok(found)
    }
}
