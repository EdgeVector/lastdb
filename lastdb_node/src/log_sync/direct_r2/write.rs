//! Exact conditional R2 PUTs brokered by the signed LastDB write-admission path.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use relay_protocol::r2_sync::{
    WriteBegin, WriteBeginAnswer, WriteCommit, WriteCommitAnswer, WriteCondition, WriteReceipt,
    WriteTarget, WRITE_BEGIN_PATH, WRITE_COMMIT_PATH,
};
use relay_protocol::Upload;
use relay_transfer::UploadSource;
use reqwest::{StatusCode, Url};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::PreparedBundle;
use crate::log_sync::relay::sign_headers;

/// Settled write result after create-only or CAS admission. Local staged bytes stay until
/// [`WriteOutcome::Committed`]; a clone collision never overwrites them.
#[derive(Clone, Debug)]
pub enum WriteOutcome {
    Committed(WriteReceipt),
    /// The authoritative store has not confirmed this exact lease yet. Retry identical bytes.
    Pending,
    /// Another object occupies the create-only key. Preserve the outbox and stop writing.
    CloneConflict,
}

impl WriteOutcome {
    /// Convert a settled outcome into a receipt, preserving clone conflicts as a typed stop.
    ///
    /// # Errors
    /// Reports pending confirmation or a same-stream clone collision without retiring local work.
    pub fn into_receipt(self) -> Result<WriteReceipt, String> {
        match self {
            Self::Committed(receipt) => Ok(receipt),
            Self::Pending => {
                Err("direct R2 upload not yet confirmed; retry the same staged file".into())
            }
            Self::CloneConflict => {
                Err("another object occupies the direct R2 file; staged work preserved".into())
            }
        }
    }
}

/// A client explicitly configured for one admission origin and one dedicated S3 bucket path.
pub struct DirectWriter {
    relay: Url,
    relay_host: String,
    bucket: Url,
    signing_key: SigningKey,
    signer: String,
    http: reqwest::Client,
    transfer: reqwest::Client,
    owner_locator: String,
}

impl DirectWriter {
    pub(in crate::log_sync) fn owner_locator(&self) -> &str {
        &self.owner_locator
    }

    /// Configure the write authority. The bucket must be a dedicated HTTPS S3 path-style endpoint.
    ///
    /// # Errors
    /// Refuses a malformed endpoint or client configuration.
    pub fn new(relay: &str, bucket: &str, signing_key: SigningKey) -> Result<Self, String> {
        let relay_url = endpoint(relay)?;
        let mut bucket = endpoint(bucket)?;
        if relay_url.path() != "/"
            || bucket.path().trim_matches('/').split('/').count() != 1
            || bucket.path() == "/"
        {
            return Err(
                "direct R2 requires an admission origin and one exact S3 bucket path".into(),
            );
        }
        if !bucket.path().ends_with('/') {
            let path = format!("{}/", bucket.path());
            bucket.set_path(&path);
        }
        let relay_host = relay_protocol::request_host(relay)
            .ok_or("direct R2 admission origin has no signing host")?;
        let signer = hex_lower(&signing_key.verifying_key().to_bytes());
        let owner_locator = relay_protocol::r2_sync::owner_locator(&signing_key.to_bytes());
        // trace-egress: public — signed node requests to the configured LastDB admission origin.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot build direct R2 admission client")?;
        let transfer = relay_transfer::upload_client_with_resolver(Some(
            super::super::blob_transfer::dns_resolver(relay),
        ))?;
        Ok(Self {
            relay: relay_url,
            relay_host,
            bucket,
            signing_key,
            signer,
            http,
            transfer,
            owner_locator,
        })
    }

    /// Require a matching exact-key receipt. The caller advances only after a durable local commit.
    ///
    /// # Errors
    /// Refuses a mismatched target or transport/admission failure. Preserve the outbox on error
    /// and on [`WriteOutcome::CloneConflict`].
    pub async fn put_bundle(
        &self,
        target: WriteTarget,
        pending: &PreparedBundle,
    ) -> Result<WriteOutcome, String> {
        if !matches!(&target, WriteTarget::Bundle { .. })
            || target.key(&self.owner_locator)? != pending.object
        {
            return Err("direct R2 write target does not match its staged bundle".into());
        }
        self.put_exact(
            target,
            WriteCondition::CreateOnly,
            &pending.upload_id,
            &pending.bytes,
        )
        .await
    }

    /// Upload exact staged bytes with a persistent request ID and an explicit condition.
    ///
    /// # Errors
    /// Transport and admission failures leave work pending. A create-only collision is
    /// [`WriteOutcome::CloneConflict`] and never overwrites the occupied object.
    pub async fn put_exact(
        &self,
        target: WriteTarget,
        condition: WriteCondition,
        upload_id: &str,
        bytes: &[u8],
    ) -> Result<WriteOutcome, String> {
        let digest = Sha256::digest(bytes);
        let begin = WriteBegin {
            owner_locator: self.owner_locator.clone(),
            target,
            upload_id: upload_id.to_owned(),
            bytes: bytes.len() as u64,
            blob_id: hex_lower(&digest),
            condition,
        };
        let scope = begin.target.database_id().unwrap_or(&self.owner_locator);
        let key = begin.validate(scope)?;
        let commit = WriteCommit {
            owner_locator: self.owner_locator.clone(),
            target: begin.target.clone(),
            upload_id: upload_id.to_owned(),
        };
        match self.call(WRITE_BEGIN_PATH, scope, &begin).await? {
            WriteBeginAnswer::Committed { receipt } => {
                return Ok(WriteOutcome::Committed(checked_receipt(&begin, receipt)?));
            }
            WriteBeginAnswer::BundleConflict => {
                if !matches!(&begin.target, WriteTarget::Bundle { .. }) {
                    return Err("direct R2 bundle conflict on a non-bundle target".into());
                }
                return Ok(WriteOutcome::CloneConflict);
            }
            WriteBeginAnswer::Upload { upload } => {
                let path = format!("{}{}", self.bucket.path(), key.as_str());
                self.send_put(upload, &path, &begin, &STANDARD.encode(digest), bytes)
                    .await?;
            }
        }
        match self.call(WRITE_COMMIT_PATH, scope, &commit).await? {
            WriteCommitAnswer::Committed { receipt } => {
                Ok(WriteOutcome::Committed(checked_receipt(&begin, receipt)?))
            }
            WriteCommitAnswer::Pending => Ok(WriteOutcome::Pending),
            WriteCommitAnswer::Conflict => Ok(WriteOutcome::CloneConflict),
        }
    }

    pub(in crate::log_sync) async fn announce(
        &self,
        database_id: &str,
        kind: relay_protocol::r2_sync::directory::AnnouncementKind,
        sealed: &[u8],
    ) -> Result<WriteReceipt, String> {
        use relay_protocol::r2_sync::directory::{Announcement, ANNOUNCE_PATH};
        let event = Announcement {
            database_id: database_id.to_owned(),
            owner_locator: self.owner_locator.clone(),
            event_id: hex_lower(&Sha256::digest(sealed)),
            kind,
            sealed: STANDARD.encode(sealed),
        };
        event.validate(database_id)?;
        let receipt: WriteReceipt = self.call(ANNOUNCE_PATH, database_id, &event).await?;
        if receipt.bytes != sealed.len() as u64
            || receipt.blob_id != event.event_id
            || receipt.etag.is_empty()
        {
            return Err("unconfirmed direct R2 announcement".into());
        }
        Ok(receipt)
    }

    async fn call<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
    ) -> Result<A, String> {
        let raw = serde_json::to_vec(payload).map_err(|_| "cannot encode direct R2 admission")?;
        let headers = sign_headers(
            &self.signing_key,
            &self.signer,
            &self.relay_host,
            scope,
            path,
            &raw,
        );
        let mut url = self.relay.clone();
        url.set_path(path);
        // trace-egress: public — signed route on the explicitly configured LastDB admission origin.
        let mut request = self.http.post(url).body(raw);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        super::metrics::record(if path == WRITE_BEGIN_PATH {
            super::metrics::Event::Begin
        } else {
            super::metrics::Event::Commit
        });
        let mut response = request
            .send()
            .await
            .map_err(|_| "direct R2 admission unavailable")?;
        let status = response.status();
        if !matches!(status, StatusCode::OK | StatusCode::FORBIDDEN) {
            return Err(format!("direct R2 admission returned HTTP {status}"));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "cannot read direct R2 admission reply")?
        {
            if body.len().saturating_add(chunk.len()) > relay_protocol::MAX_ANSWER_BYTES {
                return Err("direct R2 admission answer exceeded its size limit".into());
            }
            body.extend_from_slice(&chunk);
        }
        if status == StatusCode::FORBIDDEN {
            if let Ok(answer) = serde_json::from_slice::<relay_protocol::ErrorAnswer>(&body) {
                if answer.is_payment_failed() {
                    return Err(crate::cloud::PAYMENT_FAILED_MESSAGE.into());
                }
                if answer.code == relay_protocol::ErrorCode::PaymentRequired {
                    return Err(crate::cloud::PAYMENT_REQUIRED_MESSAGE.into());
                }
            }
            return Err(format!("direct R2 admission returned HTTP {status}"));
        }
        serde_json::from_slice(&body).map_err(|_| "invalid direct R2 admission answer".into())
    }

    async fn send_put(
        &self,
        upload: Upload,
        path: &str,
        begin: &WriteBegin,
        checksum_header: &str,
        bytes: &[u8],
    ) -> Result<(), String> {
        let url = Url::parse(&upload.url).map_err(|_| "invalid direct R2 PUT target")?;
        if url.origin() != self.bucket.origin()
            || url.path() != path
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err("direct R2 lease points outside its exact object".into());
        }
        validate_lease(&url, &upload, begin, checksum_header)?;
        let headers = relay_transfer::presigned_headers(&upload.headers, true)?;
        let upload_source = UploadSource::Bytes(Arc::from(bytes));
        // Reconcile via signed admission even on timeout, collision, or an ambiguous return.
        // Never use the provider response alone to retire local work.
        super::metrics::record(super::metrics::Event::Put);
        let _ = relay_transfer::put_presigned(
            &self.transfer,
            &upload.url,
            &headers,
            &upload_source,
            begin.bytes,
            &|_, _| {},
        )
        .await;
        Ok(())
    }
}

fn endpoint(value: &str) -> Result<Url, String> {
    let url = Url::parse(value).map_err(|_| "invalid direct R2 endpoint")?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("direct R2 write endpoints must be configured HTTPS origins".into());
    }
    Ok(url)
}

fn validate_lease(
    url: &Url,
    upload: &Upload,
    begin: &WriteBegin,
    checksum: &str,
) -> Result<(), String> {
    let mut header_names = BTreeSet::new();
    if !upload
        .headers
        .keys()
        .all(|name| header_names.insert(name.to_ascii_lowercase()))
    {
        return Err("direct R2 lease repeats a signed request header".into());
    }
    let header = |name: &str| {
        upload
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    let (condition, valid_condition) = match &begin.condition {
        WriteCondition::CreateOnly => (
            "if-none-match",
            header("if-none-match") == Some("*") && header("if-match").is_none(),
        ),
        WriteCondition::MatchEtag { etag } => (
            "if-match",
            header("if-match") == Some(etag.as_str()) && header("if-none-match").is_none(),
        ),
    };
    let mut signed = url
        .query_pairs()
        .filter(|(name, _)| name == "X-Amz-SignedHeaders");
    let (_, signed_headers) = signed
        .next()
        .ok_or("direct R2 lease has no signed header list")?;
    let bound = signed.next().is_none()
        && ["content-length", "x-amz-checksum-sha256", condition]
            .iter()
            .all(|name| signed_headers.split(';').any(|signed| signed == *name));
    if !bound
        || !valid_condition
        || header("content-length").and_then(|value| value.parse::<u64>().ok()) != Some(begin.bytes)
        || header("x-amz-checksum-sha256") != Some(checksum)
    {
        return Err(
            "direct R2 lease does not bind the requested length, digest and condition".into(),
        );
    }
    Ok(())
}

fn checked_receipt(begin: &WriteBegin, receipt: WriteReceipt) -> Result<WriteReceipt, String> {
    if receipt.bytes != begin.bytes || receipt.blob_id != begin.blob_id || receipt.etag.is_empty() {
        return Err("direct R2 receipt does not match the staged bytes".into());
    }
    Ok(receipt)
}
