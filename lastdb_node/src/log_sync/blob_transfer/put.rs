//! Begin / upload / commit for blob and hosted log-put uploads.

use std::sync::Arc;

use relay_protocol::{BlobPut, BlobPutRequest, BlobPutStage, ErrorCode};
use reqwest::header::{HeaderName, HeaderValue};
use tokio::fs;
use tokio::io::AsyncSeekExt;

use super::staging_header;
use super::url_guard;
use super::{RawSource, SIZE_REFUSED};
use crate::log_sync::relay::{CallError, RelayClient};
use relay_transfer::UploadSource;

/// How the blob is routed and whether a snapshot purpose header may be sent.
#[derive(Clone, Copy)]
pub(super) struct PutRoute {
    /// Recovery / hosted `log/put` path (snapshots, manifests, segments).
    pub(super) recovery: bool,
    /// Snapshot file or manifest: may send `x-lastdb-upload-purpose: snapshot`.
    pub(super) snapshot: bool,
}

impl PutRoute {
    pub(super) const ATTACHMENT: Self = Self {
        recovery: false,
        snapshot: false,
    };
    pub(super) const SNAPSHOT: Self = Self {
        recovery: true,
        snapshot: true,
    };
    pub(super) const SEGMENT: Self = Self {
        recovery: true,
        snapshot: false,
    };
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
        route: PutRoute,
        name: Option<&str>,
    ) -> Result<(), String> {
        let upload = self
            .begin_upload(database_id, blob_id, size, route, name)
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
        let log_put = route.recovery && self.uses_hosted_log_put();
        let uploaded = self
            .upload_with_retries(&url, &headers, &source, size)
            .await;
        if !log_put {
            uploaded.as_ref().map_err(Clone::clone)?;
        }
        match self
            .commit_blob(database_id, blob_id, size, log_put, route, name)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) => Err(uploaded.err().unwrap_or(error)),
        }
    }

    pub(super) async fn put_open_file(
        &self,
        database_id: &str,
        blob_id: &str,
        mut file: fs::File,
        route: PutRoute,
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
            route,
            name,
        )
        .await
    }

    async fn begin_upload(
        &self,
        database_id: &str,
        blob_id: &str,
        size: u64,
        route: PutRoute,
        name: Option<&str>,
    ) -> Result<Option<(String, Vec<(HeaderName, HeaderValue)>)>, String> {
        let request = BlobPutRequest {
            database_id: database_id.to_owned(),
            blob_id: blob_id.to_owned(),
            bytes: size,
            stage: BlobPutStage::Begin,
        };
        let response = self.begin_call(&request, route, name).await;
        let begin = response.map(|(answer, _)| answer).map_err(|error| {
            if staging_header::is_staging_conflict(&error) {
                return "snapshot staging is busy on the relay (another stage is open or still draining); the previous snapshot is unchanged".into();
            }
            if staging_header::is_quota_bytes(&error) {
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

    async fn begin_call(
        &self,
        request: &BlobPutRequest,
        route: PutRoute,
        name: Option<&str>,
    ) -> Result<(relay_protocol::BlobPutAnswer, bool), CallError> {
        if route.recovery && self.uses_hosted_log_put() {
            let purpose = route
                .snapshot
                .then(staging_header::for_snapshot_log_put)
                .flatten();
            match self
                .call_at::<BlobPut>(request, relay_protocol::CLOUD_LOG_PUT_PATH, purpose)
                .await
            {
                Err(error) if purpose.is_some() && staging_header::is_purpose_refusal(&error) => {
                    staging_header::note_purpose_unsupported();
                    self.call_at::<BlobPut>(request, relay_protocol::CLOUD_LOG_PUT_PATH, None)
                        .await
                }
                other => other,
            }
        } else {
            let placement = route.recovery.then_some(relay_protocol::RECOVERY_PLACEMENT);
            let header = name.map(|value| (relay_protocol::headers::FILE_NAME, value));
            self.call_with_placement::<BlobPut>(request, header.or(placement))
                .await
        }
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
        route: PutRoute,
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
            let purpose = route
                .snapshot
                .then(staging_header::for_snapshot_log_put)
                .flatten();
            self.call_at::<BlobPut>(&request, relay_protocol::CLOUD_LOG_PUT_PATH, purpose)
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
                if staging_header::is_staging_conflict(&error) {
                    return Err(
                        "snapshot staging is busy on the relay (another stage is open or still draining); the previous snapshot is unchanged".into(),
                    );
                }
                if staging_header::is_quota_bytes(&error) {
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
