//! Begin / upload / commit of an attachment upload.

use std::sync::Arc;
use tokio::io::AsyncSeekExt;

use relay_protocol::{AttachmentPut, BlobPutRequest, BlobPutStage, ErrorCode};
use reqwest::header::{HeaderName, HeaderValue};
use tokio::fs;

use super::url_guard;
use super::RawSource;
use crate::log_sync::relay::{CallError, RelayClient};
use relay_transfer::UploadSource;

/// Starts the error of a begin that the relay refused for the size of the file. The relay
/// answered HTTP 400 with code `invalid_request` and field `bytes`, and does not say its limit.
const SIZE_REFUSED: &str = "the relay refused the blob size";

/// True when live quota refused the request (`429` / `quota.bytes`).
fn is_quota_bytes(error: &CallError) -> bool {
    error.refusal(429).is_some_and(|answer| {
        answer.code == ErrorCode::RateLimited && answer.field == "quota.bytes"
    })
}

fn is_size_refusal(error: &CallError) -> bool {
    error.refusal(400).is_some_and(|answer| {
        answer.code == ErrorCode::InvalidRequest
            && answer.field == relay_protocol::error_fields::BYTES
    })
}

impl RelayClient {
    pub(super) async fn put_raw(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        raw: RawSource<'_>,
        name: Option<&str>,
    ) -> Result<(), String> {
        let upload = self.begin_upload(database_id, blob_id, size, name).await?;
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
        self.upload_with_retries(&url, &headers, &source, size)
            .await?;
        self.commit_blob(database_id, blob_id, size, name).await
    }

    pub(super) async fn put_open_file(
        &self,
        database_id: &str,
        blob_id: &str,
        mut file: fs::File,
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
        self.put_raw(
            database_id,
            blob_id,
            size,
            RawSource::File(file, start),
            name,
        )
        .await
    }

    async fn begin_upload(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        name: Option<&str>,
    ) -> Result<Option<(String, Vec<(HeaderName, HeaderValue)>)>, String> {
        let request = BlobPutRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
            bytes: size,
            stage: BlobPutStage::Begin,
        };
        let response = self.put_call(&request, name).await;
        let begin = response.map(|(answer, _)| answer).map_err(|error| {
            if is_quota_bytes(&error) {
                return "account storage is full (quota.bytes); the previous snapshot is unchanged"
                    .into();
            }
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

    async fn put_call(
        &self,
        request: &BlobPutRequest,
        name: Option<&str>,
    ) -> Result<(relay_protocol::BlobPutAnswer, bool), CallError> {
        let header = name.map(|value| (relay_protocol::headers::FILE_NAME, value));
        self.call_with_placement::<AttachmentPut>(request, header)
            .await
    }

    pub(super) async fn upload_with_retries(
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
        let progress = |done: u64| {
            if let Some(sha) = crate::log_sync::transfer_progress::active_sha() {
                crate::log_sync::transfer_progress::blob_progress(&sha, done);
            }
        };
        let uploaded = relay_transfer::put_presigned(
            &self.transfer,
            url,
            headers,
            source,
            size,
            &warn,
            &progress,
        )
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
        match self.put_call(&request, name).await {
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
                if is_quota_bytes(&error) {
                    return Err(
                        "account storage is full (quota.bytes); the previous snapshot is unchanged"
                            .into(),
                    );
                }
                Err(error.message)
            }
        }
    }
}
