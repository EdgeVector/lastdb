//! Filesystem store of the attachments, and the file helpers of the relay.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use tokio::fs;

use crate::error::{ApiError, ApiResult};

pub(crate) use relay_protocol::{error_fields, is_hex64};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// On-disk relay state under `--data-dir`.
#[derive(Clone)]
pub(crate) struct Store {
    pub(crate) root: PathBuf,
}

impl Store {
    pub(crate) async fn open(root: PathBuf) -> ApiResult<Self> {
        for sub in ["accounts", "blobs", "staging"] {
            fs::create_dir_all(root.join(sub))
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        }
        Ok(Self { root })
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }
}

pub(crate) fn require_hex64(s: &str, field: &str) -> ApiResult<()> {
    if is_hex64(s) {
        Ok(())
    } else {
        Err(ApiError::invalid(field))
    }
}

/// Read the JSON record of an upload.
pub(crate) async fn read_json(path: &Path) -> ApiResult<Value> {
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
