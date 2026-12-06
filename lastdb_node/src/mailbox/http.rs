//! ExeMem JSON and the presigned object PUT. The shared HTTPS client is the
//! one already classified for service calls and storage transfers.

use std::time::Duration;

use exemem_cloud_api::auth::{CloudApiError, PAID_ACCOUNT_REQUIRED_CODE};
use exemem_cloud_api::mailbox::{
    MailboxUploadKind, QUOTA_BYTES_FIELD, RATE_LIMITED_CODE, SIZE_EXCEEDED_FIELD,
};
use reqwest::header::{CONTENT_LENGTH, IF_NONE_MATCH};
use reqwest::{Client, Response, Url};
use serde::Serialize;

use crate::cloud_backup_client::{read_bounded_bytes, BackupTransportError};

use super::MailboxError;

const JSON_LIMIT: u64 = 16 * 1024;
const JSON_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(120);

pub(super) fn https_url(raw: &str, err: MailboxError) -> Result<Url, MailboxError> {
    let url = Url::parse(raw).map_err(|_| err)?;
    let secure = url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none();
    if secure {
        Ok(url)
    } else {
        Err(err)
    }
}

pub(super) fn field_error(field: &'static str) -> MailboxError {
    if field == SIZE_EXCEEDED_FIELD {
        MailboxError::SizeExceeded
    } else {
        MailboxError::Contract(field)
    }
}

pub(super) async fn post_json(
    http: &Client,
    url: Url,
    api_key: Option<&str>,
    body: &impl Serialize,
) -> Result<(u16, Vec<u8>), MailboxError> {
    let mut req = http.post(url.clone()).timeout(JSON_TIMEOUT).json(body);
    if let Some(key) = api_key {
        req = req.bearer_auth(key);
    }
    let resp = req.send().await.map_err(|_| MailboxError::Transport)?;
    exchange(resp, &url, JSON_LIMIT).await
}

pub(super) async fn put_object(
    http: &Client,
    url: Url,
    kind: MailboxUploadKind,
    sha256: &str,
    object: &[u8],
) -> Result<(), MailboxError> {
    let checksum =
        relay_protocol::checksum_sha256_header(sha256).ok_or(MailboxError::Contract("sha256"))?;
    let mut req = http
        .put(url.clone())
        .timeout(TRANSFER_TIMEOUT)
        .header(CONTENT_LENGTH, object.len().to_string())
        .header(relay_protocol::CHECKSUM_SHA256_HEADER, checksum)
        .body(object.to_vec());
    if kind == MailboxUploadKind::Mailbox {
        req = req.header(IF_NONE_MATCH, "*");
    }
    let (status, body) = exchange(
        req.send().await.map_err(|_| MailboxError::Transport)?,
        &url,
        JSON_LIMIT,
    )
    .await?;
    if matches!(status, 200 | 201 | 204) {
        Ok(())
    } else {
        Err(classify(Some(kind), status, &body))
    }
}

pub(super) async fn get_object(
    http: &Client,
    url: Url,
    kind: MailboxUploadKind,
    max_bytes: u64,
) -> Result<Option<Vec<u8>>, MailboxError> {
    let resp = http
        .get(url.clone())
        .timeout(TRANSFER_TIMEOUT)
        .send()
        .await
        .map_err(|_| MailboxError::Transport)?;
    if resp.status().is_redirection() || resp.url() != &url {
        return Err(MailboxError::Transport);
    }
    let status = resp.status().as_u16();
    if status == 404 {
        let _ = read_bounded_bytes(resp, JSON_LIMIT).await;
        return Ok(None);
    }
    let body = read_bounded_bytes(resp, max_bytes)
        .await
        .map_err(|err| map_read(&err))?;
    if status == 200 {
        Ok(Some(body))
    } else {
        Err(classify(Some(kind), status, &body))
    }
}

pub(super) fn classify(kind: Option<MailboxUploadKind>, status: u16, body: &[u8]) -> MailboxError {
    let parsed = serde_json::from_slice::<CloudApiError>(body).unwrap_or_default();
    let code = parsed.code.as_deref().or(parsed.error.as_deref());
    let field = parsed.field.as_deref();
    if status == 409 && kind == Some(MailboxUploadKind::Mailbox) {
        return MailboxError::WriteOnce;
    }
    if status == 403 && code == Some(PAID_ACCOUNT_REQUIRED_CODE) {
        return MailboxError::PaymentRequired;
    }
    if status == 403 && kind == Some(MailboxUploadKind::DeliverObject) {
        return MailboxError::CrossAccount;
    }
    if status == 413 || field == Some(SIZE_EXCEEDED_FIELD) {
        return MailboxError::SizeExceeded;
    }
    if status == 429 || code == Some(RATE_LIMITED_CODE) || field == Some(QUOTA_BYTES_FIELD) {
        return MailboxError::RateLimited;
    }
    MailboxError::Status(status)
}

async fn exchange(
    resp: Response,
    url: &Url,
    max_bytes: u64,
) -> Result<(u16, Vec<u8>), MailboxError> {
    if resp.status().is_redirection() || resp.url() != url {
        return Err(MailboxError::Transport);
    }
    let status = resp.status().as_u16();
    let body = read_bounded_bytes(resp, max_bytes)
        .await
        .map_err(|err| map_read(&err))?;
    Ok((status, body))
}

fn map_read(err: &BackupTransportError) -> MailboxError {
    match err {
        BackupTransportError::InvalidResponse(_) => MailboxError::SizeExceeded,
        BackupTransportError::Configuration(_) | BackupTransportError::Transport => {
            MailboxError::Transport
        }
    }
}
