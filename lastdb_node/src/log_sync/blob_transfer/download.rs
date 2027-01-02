//! Presigned attachment download (`attachment/get`) through [`relay_transfer`], the one downloader
//! of the node and the relay probe: bounded retries that continue from the bytes on disk, a slow
//! connection replaced by a fresh one, and SHA-256 verification of the whole file.

use os_compat::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use relay_protocol::{AttachmentGet, BlobGetRequest};
use relay_transfer::{Blob, DownloadAttempt, DownloadFailed};
use reqwest::header::{HeaderName, HeaderValue};
use tokio::fs;

use super::url_guard;
use crate::log_sync::relay::{CallError, RelayClient};
use crate::profile::private_fs as disk;

/// A blob fetch that failed: a relay refusal, or a later transfer or local error.
pub(in crate::log_sync) enum BlobFetchError {
    Relay(CallError),
    Other(String),
}

impl BlobFetchError {
    pub(in crate::log_sync) fn is_not_found(&self) -> bool {
        matches!(self, Self::Relay(error) if error.is_not_found())
    }

    pub(in crate::log_sync) fn message(&self) -> &str {
        match self {
            Self::Relay(error) => &error.message,
            Self::Other(message) => message,
        }
    }
}

impl From<CallError> for BlobFetchError {
    fn from(error: CallError) -> Self {
        Self::Relay(error)
    }
}

impl From<String> for BlobFetchError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for BlobFetchError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<BlobFetchError> for String {
    fn from(error: BlobFetchError) -> Self {
        match error {
            BlobFetchError::Relay(error) => error.message,
            BlobFetchError::Other(message) => message,
        }
    }
}

impl From<BlobFetchError> for CallError {
    fn from(error: BlobFetchError) -> Self {
        match error {
            BlobFetchError::Relay(error) => error,
            BlobFetchError::Other(message) => Self::text(message),
        }
    }
}

/// Log a connection of a download that another one follows: a failed try, or a slow connection
/// that was replaced.
fn warn_again(attempt: &DownloadAttempt) {
    tracing::warn!(
        target: "lastdbd::log_sync",
        outcome = %attempt.outcome,
        replaced = attempt.replaced.as_deref().unwrap_or("no"),
        offset = attempt.offset,
        received_bytes = attempt.received_bytes,
        seconds = attempt.seconds,
        "a download connection ended before the blob did; continuing on a new one"
    );
}

impl RelayClient {
    /// Fetch an attachment into `dest`: `attachment/get`, then the presigned
    /// download streamed to disk. `dest` appears only when the download is
    /// `expect_size` bytes and matches `blob_id`.
    pub(in crate::log_sync) async fn blob_get(
        &self,
        database_id: &str,
        blob_id: &str,
        expect_size: u64,
        dest: &Path,
    ) -> Result<(), String> {
        self.blob_get_checked(database_id, blob_id, expect_size, dest)
            .await
            .map_err(String::from)
    }

    pub(in crate::log_sync) async fn blob_get_checked(
        &self,
        database_id: &str,
        blob_id: &str,
        expect_size: u64,
        dest: &Path,
    ) -> Result<(), BlobFetchError> {
        let (url, headers) = self
            .presigned_get(database_id, blob_id, expect_size)
            .await?;
        let part = part_path(dest, blob_id);
        let target = part.clone();
        let opened = tokio::task::spawn_blocking(move || open_part(&target))
            .await
            .map_err(|e| format!("blob file: {e}"))?
            .map_err(|e| format!("blob file: {e}"))?;
        let mut file = fs::File::from_std(opened);
        let blob = Blob {
            url: &url,
            headers: &headers,
            sha256: blob_id,
            size: expect_size,
            label: "blob download",
        };
        let progress = |done: u64| {
            if let Some(sha) = crate::log_sync::transfer_progress::active_sha() {
                crate::log_sync::transfer_progress::blob_progress(&sha, done);
            }
        };
        let fetched = relay_transfer::get_presigned_file(
            &self.download,
            &blob,
            &mut file,
            &warn_again,
            &progress,
        )
        .await;
        drop(file);
        if let Err(failed) = fetched {
            cleanup_part(&part).await;
            return Err(BlobFetchError::Other(failed.message));
        }
        fs::rename(&part, dest)
            .await
            .map_err(|e| BlobFetchError::Other(format!("blob file: {e}")))
    }

    /// Only a confirmed missing object permits the snapshot writer to rebuild
    /// its references. Authentication, integrity and transport errors propagate.
    pub(in crate::log_sync) async fn snapshot_object(
        &self,
        database_id: &str,
        blob_id: &str,
        expected: u64,
    ) -> Result<Option<Vec<u8>>, String> {
        let request = BlobGetRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
        };
        let meta = match self.call_tracked::<AttachmentGet>(&request).await {
            Ok((meta, _)) => meta,
            Err(e)
                if e.refusal(404)
                    .is_some_and(|body| body.code == relay_protocol::ErrorCode::NotFound) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(e.into()),
        };
        if meta.blob_id != blob_id || meta.bytes != expected {
            return Err("the referenced object length changed".into());
        }
        url_guard::validate_presigned_url(&self.base, &meta.url)?;
        let headers = url_guard::presigned_headers(&meta.headers, false)?;
        match self
            .fetch_validated(
                &self.download,
                (&meta.url, &headers),
                blob_id,
                expected,
                "snapshot object",
            )
            .await
        {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.status == Some(reqwest::StatusCode::NOT_FOUND) => Ok(None),
            Err(e) => Err(e.message),
        }
    }

    /// A provider lookup reads only metadata. Retryable, authorization and
    /// malformed responses are never evidence of a missing attachment.
    pub(in crate::log_sync) async fn attachment_present(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> Result<bool, String> {
        let request = BlobGetRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
        };
        match self.call_tracked::<AttachmentGet>(&request).await {
            Ok((answer, _)) if answer.blob_id == blob_id && answer.bytes == bytes => Ok(true),
            Ok(_) => Err("attachment lookup disagrees with signed reference".into()),
            Err(err)
                if err.refusal(404).is_some_and(|answer| {
                    answer.code == relay_protocol::ErrorCode::NotFound
                        && answer.field == relay_protocol::error_fields::BLOB_SHA256
                }) =>
            {
                Ok(false)
            }
            Err(err) => Err(err.into()),
        }
    }

    pub(in crate::log_sync) async fn check_attachment(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> Result<(), String> {
        self.check_attachment_checked(database_id, blob_id, bytes)
            .await
            .map_err(String::from)
    }

    pub(in crate::log_sync) async fn check_attachment_checked(
        &self,
        database_id: &str,
        blob_id: &str,
        bytes: u64,
    ) -> Result<(), BlobFetchError> {
        self.presigned_get(database_id, blob_id, bytes)
            .await
            .map(|_| ())
    }

    async fn presigned_get(
        &self,
        database_id: &str,
        blob_id: &str,
        expect_size: u64,
    ) -> Result<(String, Vec<(HeaderName, HeaderValue)>), BlobFetchError> {
        mutation_log::Hex32::from_hex(blob_id)
            .map_err(|_| "blob digest is not 64 lowercase hex characters")?;
        let request = BlobGetRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
        };
        let meta = self.call::<AttachmentGet>(&request).await?;
        url_guard::validate_presigned_url(&self.base, &meta.url)?;
        let headers = url_guard::presigned_headers(&meta.headers, false)?;
        if meta.blob_id != blob_id || meta.bytes != expect_size {
            return Err(BlobFetchError::Other(format!(
                "blob.get size differs from its entry for {blob_id}"
            )));
        }
        Ok((meta.url, headers))
    }

    /// The whole blob in memory, at most `relay_transfer::MAX_MEMORY_BLOB_BYTES`. The downloader
    /// refuses a redirect and an answer from another URL than the one `url_guard` accepted.
    async fn fetch_validated(
        &self,
        client: &reqwest::Client,
        (url, headers): (&str, &[(HeaderName, HeaderValue)]),
        blob_id: &str,
        size: u64,
        label: &str,
    ) -> Result<Vec<u8>, DownloadFailed> {
        let blob = Blob {
            url,
            headers,
            sha256: blob_id,
            size,
            label,
        };
        let progress = |done: u64| {
            if let Some(sha) = crate::log_sync::transfer_progress::active_sha() {
                crate::log_sync::transfer_progress::blob_progress(&sha, done);
            }
        };
        relay_transfer::get_presigned_bytes(client, &blob, &warn_again, &progress)
            .await
            .map(|(bytes, _)| bytes)
    }
}

fn part_path(dest: &Path, blob_id: &str) -> PathBuf {
    let suffix = uuid::Uuid::new_v4().simple();
    dest.with_file_name(format!(".{blob_id}.{suffix}.part"))
}

fn open_part(part: &Path) -> std::io::Result<std::fs::File> {
    if let Some(parent) = part.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    disk::remove_private(part)?;
    let file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(part)?;
    os_compat::set_permissions(&file, std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

async fn cleanup_part(part: &Path) {
    let path = part.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || disk::remove_private(&path)).await;
}
