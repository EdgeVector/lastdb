//! LastDB Cloud JSON and the presigned object PUT. The shared HTTPS client is the
//! one already classified for service calls and storage transfers.

use std::time::Duration;

use lastdb_cloud_api::decode::CloudReplyError;
use lastdb_cloud_api::error::CloudErrorCode;
use lastdb_cloud_api::mailbox::{MailboxUploadKind, CROSS_ACCOUNT_FIELD, SIZE_EXCEEDED_FIELD};
use reqwest::header::{CONTENT_LENGTH, IF_NONE_MATCH, USER_AGENT};
use reqwest::{Client, Response, Url};
use serde::Serialize;

use crate::cloud_backup_client::{read_bounded_bytes, BackupTransportError};

use super::MailboxError;

const JSON_LIMIT: u64 = 16 * 1024;
const JSON_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(120);
const PUT_TRIES: u32 = 4;
const PUT_RETRY_BASE_MS: u64 = 500;

pub(super) fn https_url(raw: &str, err: MailboxError) -> Result<Url, MailboxError> {
    let url = Url::parse(raw).map_err(|_| err)?;
    let secure = url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none();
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
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match put_object_once(http, &url, kind, &checksum, object).await {
            Ok(()) => return Ok(()),
            Err(err) if err.is_transient() && attempt < PUT_TRIES => {
                let shift = attempt.saturating_sub(1).min(4);
                let delay = Duration::from_millis(PUT_RETRY_BASE_MS.saturating_mul(1u64 << shift));
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn put_object_once(
    http: &Client,
    url: &Url,
    kind: MailboxUploadKind,
    checksum: &str,
    object: &[u8],
) -> Result<(), MailboxError> {
    let mut req = http
        .put(url.clone())
        .timeout(TRANSFER_TIMEOUT)
        .header(CONTENT_LENGTH, object.len().to_string())
        .header(relay_protocol::CHECKSUM_SHA256_HEADER, checksum)
        .body(object.to_vec());
    if kind == MailboxUploadKind::Mailbox {
        req = req.header(IF_NONE_MATCH, "*");
    }
    let (status, _) = exchange(
        req.send().await.map_err(|_| MailboxError::Transport)?,
        url,
        JSON_LIMIT,
    )
    .await?;
    if matches!(status, 200 | 201 | 204) {
        Ok(())
    } else {
        Err(classify_storage(kind, true, status))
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
        .header(
            USER_AGENT,
            format!("LastDB-Mailbox/{}", crate::version::build_version()),
        )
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
        Err(classify_storage(kind, false, status))
    }
}

/// A LastDB Cloud refusal of a mailbox route: the one closed error type, matched by code.
/// An answer that is not that type is reported by its status only.
pub(super) fn classify_api<R: lastdb_cloud_api::route::Route>(
    kind: Option<MailboxUploadKind>,
    status: u16,
    body: &[u8],
) -> MailboxError
where
    R::Reply: serde::de::DeserializeOwned,
{
    let Err(CloudReplyError::Refused { error, .. }) =
        lastdb_cloud_api::decode::decode_json_reply::<R>(status, body)
    else {
        return MailboxError::Status(status);
    };
    // `quota_exceeded`, or the older `rate_limited` with field `quota.bytes` that a deployed
    // mailbox still sends: one meaning, never retried.
    if error.is_quota_exceeded() {
        return MailboxError::StorageFull;
    }
    match (error.code, error.field.as_deref()) {
        (CloudErrorCode::AlreadyExists, _) if kind == Some(MailboxUploadKind::Mailbox) => {
            MailboxError::WriteOnce
        }
        (CloudErrorCode::PaidAccountRequired, _) => MailboxError::PaymentRequired,
        (CloudErrorCode::Forbidden, Some(CROSS_ACCOUNT_FIELD))
            if kind == Some(MailboxUploadKind::DeliverObject) =>
        {
            MailboxError::CrossAccount
        }
        (CloudErrorCode::InvalidRequest, Some(SIZE_EXCEEDED_FIELD)) => MailboxError::SizeExceeded,
        (CloudErrorCode::RateLimited, _) => MailboxError::RateLimited,
        // A code this build does not know is read by its status alone.
        (CloudErrorCode::Unknown, _) if status == 429 => MailboxError::RateLimited,
        _ => MailboxError::Status(status),
    }
}

fn classify_storage(kind: MailboxUploadKind, is_put: bool, status: u16) -> MailboxError {
    if is_put && kind == MailboxUploadKind::Mailbox && matches!(status, 409 | 412) {
        return MailboxError::WriteOnce;
    }
    if status == 413 {
        return MailboxError::SizeExceeded;
    }
    if status == 429 {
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
