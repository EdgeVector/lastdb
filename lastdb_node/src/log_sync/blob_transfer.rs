//! Moving a blob between a file and the relay without holding it in memory.
//!
//! `blob.put` streams the file to the presigned upload URL in chunks via
//! positional reads (`read_at`). `blob.get` (in [`download`]) streams the
//! presigned download into a part file next to the destination, hashing as the
//! bytes pass, and renames it into place only when the size and SHA-256 match.
//! Memory use does not depend on the size of the blob.
//!
//! A transfer fails when the connection stalls, not when it is slow. A download also replaces a
//! connection that trickles and continues at the same byte (see [`relay_transfer`], the one
//! uploader and the one downloader of the node and the relay probe).

mod download;
mod sweep;
mod url_guard;

pub(super) use relay_transfer::describe;
use relay_transfer::UploadSource;
pub(super) use sweep::{Dropped, FileInventory, HeadAt, DROP_BATCH};
pub(super) use url_guard::dns_resolver;

use std::path::Path;
use std::sync::Arc;

use relay_protocol::{BlobPut, BlobPutRequest, BlobPutStage, ErrorCode};
use reqwest::header::{HeaderName, HeaderValue};
use tokio::fs;
use tokio::io::AsyncSeekExt;

use super::relay::{CallError, RelayClient};

/// Starts the error of a `blob.put` begin that the relay refused for the size of the blob.
/// The relay answered HTTP 400 with code `invalid_request` and field `bytes`: it holds a limit
/// on one blob, and this blob is over it. The relay does not say what the limit is.
pub(super) const SIZE_REFUSED: &str = "the relay refused the blob size";

/// True when `error` is the answer of a relay to a blob that is larger than it accepts.
fn is_size_refusal(error: &CallError) -> bool {
    error.refusal(400).is_some_and(|answer| {
        answer.code == ErrorCode::InvalidRequest
            && answer.field == relay_protocol::error_fields::BYTES
    })
}

enum RawSource<'a> {
    File(fs::File, u64),
    Bytes(&'a [u8]),
}

impl RelayClient {
    /// Send signed filenames only to a configured LastDB Cloud relay or
    /// the explicitly opted-in local reference relay.
    pub(in crate::log_sync) fn uses_named_files(&self) -> bool {
        Self::named_files_at(&self.base)
    }

    pub(in crate::log_sync) fn named_files_at(base: &str) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(base).is_some()
            || (crate::cloud::is_loopback_http_url(base)
                && std::env::var("LASTDB_NAMED_FILES_LOCAL").as_deref() == Ok("1"))
    }

    /// Configured hosted relays use the log upload route. Explicit loopback
    /// reference relays opt in for proof runs with `LASTDB_HOSTED_LOG_PUT=1`.
    pub(in crate::log_sync) fn uses_hosted_log_put(&self) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(&self.base).is_some()
            || (crate::cloud::is_loopback_http_url(&self.base)
                && std::env::var("LASTDB_HOSTED_LOG_PUT").ok().as_deref() == Some("1"))
    }

    /// Put the file at `source` on the relay: `blob.put` begin, the presigned
    /// upload streamed from the file, commit.
    pub(super) async fn blob_put(
        &self,
        database_id: &str,
        blob_id: &str,
        source: &Path,
    ) -> Result<(), String> {
        let file = fs::File::open(source)
            .await
            .map_err(|e| format!("blob file: {e}"))?;
        let name = if self.uses_named_files()
            && source.parent().is_some_and(|p| p.ends_with("file-blobs"))
        {
            Some(
                source
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|n| relay_protocol::is_hex64(n))
                    .ok_or("invalid stored attachment filename")?,
            )
        } else {
            None
        };
        self.put_file(database_id, blob_id, file, None, name).await
    }

    /// Stream a linked file's encrypted spool before acknowledging its write.
    pub(super) async fn blob_put_named(
        &self,
        database_id: &str,
        blob_id: &str,
        source: &Path,
        name: &str,
    ) -> Result<(), String> {
        if !self.uses_named_files() || !relay_protocol::is_hex64(name) {
            return Err("invalid linked file upload".into());
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(source)
            .await
            .map_err(|_| "cannot open the linked file upload")?;
        let metadata = file
            .metadata()
            .await
            .map_err(|_| "cannot check the linked file upload")?;
        if !crate::offline_home::is_private_file(&metadata) {
            return Err("linked file upload is not private".into());
        }
        self.put_file(database_id, blob_id, file, None, Some(name))
            .await
    }

    /// Snapshot files are already open. Record attachments use the default placement.
    pub(super) async fn put_snapshot_file(
        &self,
        database_id: &str,
        blob_id: &str,
        file: fs::File,
    ) -> Result<(), String> {
        self.put_file(
            database_id,
            blob_id,
            file,
            Some(relay_protocol::RECOVERY_PLACEMENT),
            None,
        )
        .await
    }

    async fn put_file(
        &self,
        database_id: &str,
        blob_id: &str,
        mut file: fs::File,
        placement: Option<(&'static str, &'static str)>,
        name: Option<&str>,
    ) -> Result<(), String> {
        let len = file
            .metadata()
            .await
            .map_err(|e| format!("blob file: {e}"))?
            .len();
        let start = file
            .stream_position()
            .await
            .map_err(|e| format!("blob file: {e}"))?;
        let size = len.saturating_sub(start);
        let source = RawSource::File(file, start);
        self.put_source(database_id, blob_id, size, source, placement, name)
            .await
    }

    /// Seed a missing attachment for an older database on the ordinary file route.
    pub(super) async fn put_attachment_bytes(
        &self,
        database_id: &str,
        blob_id: &str,
        data: &[u8],
        name: Option<&str>,
    ) -> Result<(), String> {
        self.put_source(
            database_id,
            blob_id,
            data.len() as u64,
            RawSource::Bytes(data),
            None,
            name,
        )
        .await
    }

    /// In-memory snapshot manifests, snapshot files and signed mutation segments.
    pub(super) async fn put_recovery_bytes(
        &self,
        database_id: &str,
        blob_id: &str,
        data: &[u8],
    ) -> Result<(), String> {
        self.put_source(
            database_id,
            blob_id,
            data.len() as u64,
            RawSource::Bytes(data),
            Some(relay_protocol::RECOVERY_PLACEMENT),
            None,
        )
        .await
    }

    async fn put_source(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        raw: RawSource<'_>,
        placement: Option<(&'static str, &'static str)>,
        name: Option<&str>,
    ) -> Result<(), String> {
        let upload = self
            .begin_upload(database_id, blob_id, size, placement, name)
            .await?;
        let Some((url, headers)) = upload else {
            return Ok(());
        };
        let source = match raw {
            RawSource::File(file, start) => UploadSource::File {
                file: Arc::new(file.into_std().await),
                start,
                size,
            },
            RawSource::Bytes(data) => UploadSource::Bytes(Arc::from(data)),
        };
        let log_put = placement.is_some() && self.uses_hosted_log_put();
        let uploaded = self
            .upload_with_retries(&url, &headers, &source, size)
            .await;
        if !log_put {
            uploaded.as_ref().map_err(Clone::clone)?;
        }
        // A lost PUT response can follow a successful upload. The server's commit
        // check resolves that ambiguity before any spool entry is acknowledged.
        match self
            .commit_blob(database_id, blob_id, size, log_put, name)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) => Err(uploaded.err().unwrap_or(error)),
        }
    }

    async fn begin_upload(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        placement: Option<(&'static str, &'static str)>,
        name: Option<&str>,
    ) -> Result<Option<(String, Vec<(HeaderName, HeaderValue)>)>, String> {
        let request = BlobPutRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
            bytes: size,
            stage: BlobPutStage::Begin,
        };
        let response = if placement.is_some() && self.uses_hosted_log_put() {
            self.call_at::<BlobPut>(&request, relay_protocol::CLOUD_LOG_PUT_PATH, None)
                .await
        } else {
            let header = name.map(|value| (relay_protocol::headers::FILE_NAME, value));
            self.call_with_placement::<BlobPut>(&request, header.or(placement))
                .await
        };
        let begin = response.map(|(answer, _)| answer).map_err(|error| {
            if size > 0 && is_size_refusal(&error) {
                format!("{SIZE_REFUSED}: {size} bytes")
            } else {
                error.message
            }
        })?;
        if begin.stage != BlobPutStage::Begin || begin.blob_id != blob_id {
            return Err("blob.put begin returned a different blob or stage".into());
        }
        if begin.upload.is_none() {
            if let Some(usage) = &self.usage {
                usage.complete_pending_blob(database_id, blob_id, size)?;
            }
            return Ok(None);
        }
        let upload = begin.upload.ok_or("blob.put begin has no upload.url")?;
        url_guard::validate_presigned_url(&self.base, &upload.url)?;
        if let Some(expected) = name.filter(|_| !crate::cloud::is_loopback_http_url(&self.base)) {
            let url = reqwest::Url::parse(&upload.url).map_err(|_| "invalid attachment URL")?;
            if url.path().rsplit('/').next() != Some(expected) {
                return Err("the relay changed the attachment filename".into());
            }
        }
        let headers = url_guard::presigned_headers(&upload.headers, true)?;
        Ok(Some((upload.url, headers)))
    }

    async fn upload_with_retries(
        &self,
        url: &str,
        headers: &[(HeaderName, HeaderValue)],
        source: &UploadSource,
        size: u64,
    ) -> Result<(), String> {
        let warn = |tried: u32, attempt: &relay_transfer::Attempt| {
            tracing::warn!(
                target: "lastdbd::log_sync",
                outcome = %attempt.outcome,
                seconds = attempt.seconds,
                sent_bytes = attempt.sent_bytes,
                replaced = attempt.replaced.as_deref().unwrap_or("no"),
                tried,
                "blob upload got a transient store status or no answer, or its connection was slow from the start; sending the blob again"
            );
        };
        let uploaded =
            relay_transfer::put_presigned(&self.transfer, url, headers, source, size, &warn)
                .await
                .map_err(|failed| failed.message)?;
        let status = uploaded.status;
        if status.is_redirection() {
            return Err(format!("blob upload unexpected redirect HTTP {status}"));
        }
        url_guard::validate_presigned_url(&self.base, &uploaded.final_url)?;
        if !status.is_success() {
            return Err(format!("blob upload HTTP {status}"));
        }
        Ok(())
    }

    async fn commit_blob(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        log_put: bool,
        name: Option<&str>,
    ) -> Result<(), String> {
        let request = BlobPutRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
            bytes: size,
            stage: BlobPutStage::Commit,
        };
        if let Some(usage) = &self.usage {
            usage.blob_begins(database_id, blob_id, size)?;
        }
        let answer = if log_put {
            self.call_at::<BlobPut>(&request, relay_protocol::CLOUD_LOG_PUT_PATH, None)
                .await
        } else {
            let header = name.map(|value| (relay_protocol::headers::FILE_NAME, value));
            self.call_with_placement::<BlobPut>(&request, header).await
        };
        match answer {
            Ok((answer, _))
                if answer.stage == BlobPutStage::Commit
                    && answer.blob_id == blob_id
                    && answer.upload.is_none() =>
            {
                if let Some(usage) = &self.usage {
                    usage.blob_ends(database_id, blob_id, size, true)?;
                }
                Ok(())
            }
            Ok(_) => Err("blob.put commit returned a different blob or stage".into()),
            Err(error) => {
                let refused = error
                    .status
                    .is_some_and(|status| matches!(status, 400 | 403 | 404 | 409));
                if let Some(usage) = self.usage.as_ref().filter(|_| refused) {
                    usage.blob_ends(database_id, blob_id, size, false)?;
                }
                Err(error.message)
            }
        }
    }
}
