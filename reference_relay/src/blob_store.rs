//! Content-addressed blob storage isolated per `database_id`. A blob is never held whole in memory.
//!
//! Upload: `stage_begin` records the claimed size and digest under `staging/<database_id>/`,
//! `stage_put` streams the request body to a unique `.part.<id>` file while hashing it, and
//! refuses the file unless `x-amz-checksum-sha256`, byte count, and SHA-256 match the claim.
//! `stage_commit` records per-database ownership at `blobs/<database_id>/<blob_id>` first, then
//! moves the verified file into `blobs/<blob_id>`, and removes the pending records of the digest.
//! Download opens the file only when that database owns the digest, and the HTTP layer streams
//! it in chunks. `blob_sweep` lists the blobs a database owns and drops them.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use app_identity_crypto::hex_lower;
use axum::body::Bytes;
use futures::{Stream, StreamExt};
use relay_protocol::{checksum_sha256_header, error_fields, CHECKSUM_SHA256_HEADER};
use sha2::{Digest, Sha256};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use crate::error::{ApiError, ApiResult};
use crate::store::{atomic_write, is_hex64, now_ms, read_json, require_hex64, Store};

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(1);
static PART_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Removes an in-flight `.part.<id>` file if the upload fails or its connection is dropped.
pub(crate) struct PartGuard(Option<PathBuf>);

impl PartGuard {
    pub(crate) fn new(part: PathBuf) -> Self {
        Self(Some(part))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for PartGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl Store {
    /// True when `database_id` currently owns a committed blob `blob_id` of `bytes` bytes.
    pub(crate) fn blob_exists(&self, database_id: &str, blob_id: &str, bytes: u64) -> bool {
        bytes > 0
            && is_hex64(database_id)
            && is_hex64(blob_id)
            && std::fs::metadata(self.db_blob_marker(database_id, blob_id)).is_ok()
            && std::fs::metadata(self.blob_path(blob_id)).is_ok_and(|meta| meta.len() == bytes)
    }

    pub(crate) async fn record_file_exists(&self, database_id: &str, blob_id: &str) -> bool {
        fs::metadata(self.db_blob_marker(database_id, blob_id))
            .await
            .is_ok()
            && self.committed_len(blob_id).await.is_some()
    }

    async fn committed_len(&self, blob_id: &str) -> Option<u64> {
        match fs::metadata(self.blob_path(blob_id)).await {
            Ok(meta) if meta.len() > 0 => Some(meta.len()),
            _ => None,
        }
    }

    /// True when `database_id` already committed `blob_id` with length `bytes`.
    /// Fails with 400 `bytes` if `database_id` owns `blob_id` at a different length.
    pub(crate) async fn has_blob(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> ApiResult<bool> {
        require_hex64(database_id, error_fields::DATABASE_ID)?;
        require_hex64(blob_id, error_fields::BLOB_ID)?;
        let marker = self.db_blob_marker(database_id, blob_id);
        if fs::metadata(&marker).await.is_err() {
            return Ok(false);
        }
        let Some(len) = self.committed_len(blob_id).await else {
            // A commit that wrote the marker and stopped before the content: drop the claim so a
            // later begin can stage the bytes again. `blob.list` already skips such markers.
            let _ = fs::remove_file(&marker).await;
            return Ok(false);
        };
        if len != bytes {
            return Err(ApiError::invalid(error_fields::BYTES));
        }
        Ok(true)
    }

    pub(crate) async fn stage_begin(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> ApiResult<String> {
        require_hex64(database_id, error_fields::DATABASE_ID)?;
        require_hex64(blob_id, error_fields::BLOB_ID)?;
        if bytes == 0 {
            return Err(ApiError::invalid(error_fields::BYTES));
        }
        let seq = TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
        let token = format!("{blob_id}-{}-{seq}", now_ms());
        let dir = self.staging_dir(database_id);
        fs::create_dir_all(&dir)
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        let meta = serde_json::json!({ "blob_id": blob_id, "bytes": bytes });
        let path = dir.join(format!("{token}.meta.json"));
        atomic_write(
            &path,
            &serde_json::to_vec(&meta).map_err(|_| ApiError::unavailable(error_fields::STORAGE))?,
        )
        .await?;
        Ok(token)
    }

    /// Stream an upload body into a unique `.part.<id>` file for `(database_id, token)`, hashing
    /// as the bytes pass. Only a complete, digest-verified upload whose staging claim still holds
    /// is renamed to `token`.
    pub(crate) async fn stage_put<S>(
        &self,
        blob_lock: &tokio::sync::Mutex<()>,
        database_id: &str,
        token: &str,
        checksum: Option<&str>,
        mut body: S,
    ) -> ApiResult<()>
    where
        S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
    {
        let (blob_id, expected) = {
            let _blob_guard = blob_lock.lock().await;
            self.staged_claim(database_id, token).await?
        };
        let expected_checksum = checksum_sha256_header(&blob_id);
        if checksum.is_none() || checksum != expected_checksum.as_deref() {
            return Err(ApiError::invalid(CHECKSUM_SHA256_HEADER));
        }
        let attempt = PART_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = self.staging_dir(database_id);
        let part = dir.join(format!("{token}.part.{attempt}"));
        let mut guard = PartGuard::new(part.clone());
        let (count, digest) = receive(&part, &mut body, expected).await?;
        if count != expected {
            return Err(ApiError::invalid(error_fields::BYTES));
        }
        if digest != blob_id {
            return Err(ApiError::invalid(error_fields::BLOB_ID));
        }
        let _blob_guard = blob_lock.lock().await;
        if self.staged_claim(database_id, token).await.is_ok() {
            fs::rename(&part, dir.join(token))
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
            guard.disarm();
            return Ok(());
        }
        let committed = self.has_blob(database_id, &blob_id, expected).await?;
        let _ = fs::remove_file(&part).await;
        guard.disarm();
        if committed {
            Ok(())
        } else {
            Err(ApiError::not_found(error_fields::UPLOAD_TOKEN))
        }
    }

    /// The `(blob_id, bytes)` that `stage_begin` recorded for `(database_id, token)`.
    async fn staged_claim(&self, database_id: &str, token: &str) -> ApiResult<(String, u64)> {
        require_hex64(database_id, error_fields::DATABASE_ID)?;
        if !valid_token(token) {
            return Err(ApiError::not_found(error_fields::UPLOAD_TOKEN));
        }
        let meta_path = self
            .staging_dir(database_id)
            .join(format!("{token}.meta.json"));
        let meta = read_json(&meta_path)
            .await
            .map_err(|_| ApiError::not_found(error_fields::UPLOAD_TOKEN))?;
        let blob_id = meta
            .get("blob_id")
            .and_then(serde_json::Value::as_str)
            .filter(|s| is_hex64(s) && token.starts_with(s))
            .ok_or_else(|| ApiError::invalid(error_fields::BLOB_ID))?
            .to_owned();
        let bytes = meta
            .get("bytes")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| ApiError::invalid(error_fields::BYTES))?;
        Ok((blob_id, bytes))
    }

    /// Publish a staged upload for `database_id`. Repeat commits of an already-committed
    /// `(database_id, blob_id, bytes)` succeed idempotently; a differing `bytes` answers 409.
    pub(crate) async fn stage_commit(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> ApiResult<()> {
        require_hex64(database_id, error_fields::DATABASE_ID)?;
        require_hex64(blob_id, error_fields::BLOB_ID)?;
        if bytes == 0 {
            return Err(ApiError::invalid(error_fields::BYTES));
        }
        let marker = self.db_blob_marker(database_id, blob_id);
        let blob_path = self.blob_path(blob_id);
        if fs::metadata(&marker).await.is_ok() {
            if let Some(existing) = self.committed_len(blob_id).await {
                if existing != bytes {
                    return Err(ApiError::conflict(error_fields::BYTES));
                }
                self.clear_pending(database_id, blob_id).await;
                return Ok(());
            }
            let _ = fs::remove_file(&marker).await;
        }
        let Some(staging) = self.find_staging(database_id, blob_id).await? else {
            return Err(ApiError::not_found(error_fields::BLOB_ID));
        };
        let len = fs::metadata(&staging)
            .await
            .map_err(|_| ApiError::not_found(error_fields::BLOB_ID))?
            .len();
        if len != bytes {
            return Err(ApiError::conflict(error_fields::BYTES));
        }
        // Claim ownership before the content is visible under `blobs/`. A crash between the old
        // order (rename, then marker) left a content file that `blob.list` and `blob.drop` cannot
        // name; with log segments a retry often uses another digest, so that file stayed forever.
        if let Some(parent) = marker.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        }
        atomic_write(&marker, b"").await?;
        if fs::rename(&staging, &blob_path).await.is_err() {
            if fs::metadata(&blob_path).await.is_err() {
                let _ = fs::remove_file(&marker).await;
            }
            return Err(ApiError::unavailable(error_fields::DATA_DIR));
        }
        // No pending record of the digest outlives its commit.
        self.clear_pending(database_id, blob_id).await;
        Ok(())
    }

    /// Read a completed staged upload for `(database_id, blob_id)` when one exists.
    pub(crate) async fn read_staged_blob(
        &self,
        database_id: &str,
        blob_id: &str,
    ) -> ApiResult<Option<Vec<u8>>> {
        let Some(path) = self.find_staging(database_id, blob_id).await? else {
            return Ok(None);
        };
        fs::read(&path)
            .await
            .map(Some)
            .map_err(|_| ApiError::not_found(error_fields::BLOB_ID))
    }

    /// Find a completed staging file for `(database_id, blob_id)` if one exists.
    async fn find_staging(&self, database_id: &str, blob_id: &str) -> ApiResult<Option<PathBuf>> {
        let dir = self.staging_dir(database_id);
        let mut rd = match fs::read_dir(&dir).await {
            Ok(rd) => rd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
        };
        let prefix = format!("{blob_id}-");
        while let Some(ent) = rd
            .next_entry()
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
        {
            let name = ent.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(&prefix) && !name.contains('.') {
                return Ok(Some(ent.path()));
            }
        }
        Ok(None)
    }

    pub(crate) async fn blob_meta(
        &self,
        database_id: &str,
        blob_id: &str,
    ) -> ApiResult<(u64, PathBuf)> {
        require_hex64(database_id, error_fields::DATABASE_ID)?;
        require_hex64(blob_id, error_fields::BLOB_ID)?;
        fs::metadata(self.db_blob_marker(database_id, blob_id))
            .await
            .map_err(|_| ApiError::not_found(error_fields::BLOB_SHA256))?;
        let path = self.blob_path(blob_id);
        let meta = fs::metadata(&path)
            .await
            .map_err(|_| ApiError::not_found(error_fields::BLOB_SHA256))?;
        Ok((meta.len(), path))
    }

    /// Open a stored blob owned by `database_id` for chunked reading, with its length.
    pub(crate) async fn open_blob(
        &self,
        database_id: &str,
        blob_id: &str,
    ) -> ApiResult<(fs::File, u64)> {
        let (len, path) = self.blob_meta(database_id, blob_id).await?;
        let file = fs::File::open(&path)
            .await
            .map_err(|_| ApiError::not_found(error_fields::BLOB_SHA256))?;
        Ok((file, len))
    }

    pub(crate) fn blob_path(&self, blob_id: &str) -> PathBuf {
        self.root.join("blobs").join(blob_id)
    }

    pub(crate) fn db_blob_marker(&self, database_id: &str, blob_id: &str) -> PathBuf {
        self.root.join("blobs").join(database_id).join(blob_id)
    }

    pub(crate) fn staging_dir(&self, database_id: &str) -> PathBuf {
        self.root.join("staging").join(database_id)
    }
}

fn valid_token(token: &str) -> bool {
    token.split_once('-').is_some_and(|(sha, suffix)| {
        is_hex64(sha)
            && !suffix.is_empty()
            && !suffix.starts_with('-')
            && !suffix.ends_with('-')
            && suffix.bytes().all(|b| b.is_ascii_digit() || b == b'-')
    })
}

/// Write `body` to `part`, stopping with an error once more than `limit` bytes
/// arrive. Returns the byte count and the lowercase-hex SHA-256 of what passed.
/// Write a request body of at most `limit` bytes to `part`. Its length and SHA-256.
pub(crate) async fn receive<S>(part: &Path, body: &mut S, limit: u64) -> ApiResult<(u64, String)>
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let mut file = fs::File::create(part)
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    let mut hasher = Sha256::new();
    let mut count = 0u64;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| ApiError::invalid(error_fields::BODY))?;
        count += chunk.len() as u64;
        if count > limit {
            return Err(ApiError::invalid(error_fields::BYTES));
        }
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    }
    file.flush()
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    Ok((count, hex_lower(&hasher.finalize())))
}
