//! Exact encrypted PUTs authorized by the signed cloud-log admission route.

use std::sync::Arc;
use std::time::Duration;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cloud_log_storage::{
    directory::{AnnouncementKind, Directory, DIRECTORY_LIMIT},
    legacy_proof::{
        WriteBeginAnswer, WriteCommit, WriteCommitAnswer, WRITE_BEGIN_PATH, WRITE_COMMIT_PATH,
    },
    CloudLogAnswer, CloudLogPut, ObjectKey, WriteBegin, WriteCondition, WriteReceipt, WriteTarget,
    CLOUD_LOG_PUT_PATH,
};
use relay_protocol::Upload;
use relay_transfer::UploadSource;
use reqwest::Url;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::{DirectRead, Fetch, PreparedBundle};

mod admission;
mod qualification;

/// The result of an exact PUT. Directory publication remains server-owned.
#[derive(Clone, Debug)]
pub enum WriteOutcome {
    /// The server has verified and published the object.
    Committed(WriteReceipt),
    /// The store accepted a checksum-bound PUT and returned its ETag.
    Uploaded(WriteReceipt),
    /// The server has not yet confirmed this exact lease. Retry identical bytes.
    Pending,
    /// Another object occupies the create-only key. Preserve the staged work.
    CloneConflict,
}

impl WriteOutcome {
    /// Return the store or server receipt. Only the server can publish discovery metadata.
    ///
    /// # Errors
    /// Reports pending confirmation or a same-stream clone collision.
    pub fn into_receipt(self) -> Result<WriteReceipt, String> {
        match self {
            Self::Committed(receipt) | Self::Uploaded(receipt) => Ok(receipt),
            Self::Pending => {
                Err("direct R2 upload not yet confirmed; retry the same staged file".into())
            }
            Self::CloneConflict => {
                Err("another object occupies the direct R2 file; staged work preserved".into())
            }
        }
    }
}

/// The signed relay grants a URL for each individual upload.
pub struct DirectWriter {
    admission: Admission,
    proof: Option<qualification::ProofScope>,
    transfer: reqwest::Client,
    owner_locator: String,
}

struct Admission {
    relay: Url,
    relay_host: String,
    signing_key: SigningKey,
    signer: String,
    http: reqwest::Client,
}

impl DirectWriter {
    pub(in crate::log_sync) fn owner_locator(&self) -> &str {
        &self.owner_locator
    }

    /// Configure the signed admission origin.
    ///
    /// # Errors
    /// Refuses a malformed endpoint or client configuration.
    pub fn new(relay: &str, signing_key: SigningKey) -> Result<Self, String> {
        let owner_locator = cloud_log_storage::owner_locator(&signing_key.to_bytes());
        let admission = Admission::new(relay, signing_key)?;
        let transfer = relay_transfer::upload_client_with_resolver(Some(
            super::super::blob_transfer::dns_resolver(relay),
        ))?;
        Ok(Self {
            admission,
            proof: None,
            transfer,
            owner_locator,
        })
    }

    /// Upload a staged bundle without allowing a different object key.
    ///
    /// # Errors
    /// Refuses a mismatched target or transport failure.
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

    /// Upload exact staged bytes with a persistent request ID.
    ///
    /// # Errors
    /// Refuses mutable targets outside the isolated proof or an invalid lease.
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
        begin.validate(scope)?;
        if self.proof.is_some() {
            return self.put_proof(&begin, scope, bytes, &digest).await;
        }
        if begin.condition != WriteCondition::CreateOnly || begin.target.is_mutable() {
            return Err("only the service may publish direct R2 directory objects".into());
        }
        let put = CloudLogPut {
            owner_locator: begin.owner_locator.clone(),
            target: begin.target.clone(),
            upload_id: begin.upload_id.clone(),
            bytes: begin.bytes,
            blob_id: begin.blob_id.clone(),
        };
        put.validate(scope)?;
        match self.call(CLOUD_LOG_PUT_PATH, scope, &put).await? {
            CloudLogAnswer::Committed { receipt } => {
                Ok(WriteOutcome::Committed(checked_receipt(&begin, receipt)?))
            }
            CloudLogAnswer::BundleConflict => bundle_conflict(&begin),
            CloudLogAnswer::Upload { upload } => {
                relay_transfer::validate_presigned_url(self.admission.relay.as_str(), &upload.url)?;
                let url = Url::parse(&upload.url).map_err(|_| "invalid direct R2 PUT target")?;
                qualification::validate_lease(&url, &upload, &begin, &STANDARD.encode(&digest))?;
                if let Some(etag) = self.send_upload(&upload, bytes).await? {
                    return Ok(WriteOutcome::Uploaded(WriteReceipt {
                        bytes: begin.bytes,
                        blob_id: begin.blob_id,
                        etag,
                    }));
                }
                // An ambiguous or rejected PUT may already have landed. Repeat only the
                // identical signed request, so the server can reconcile the existing lease.
                match self.call(CLOUD_LOG_PUT_PATH, scope, &put).await? {
                    CloudLogAnswer::Committed { receipt } => {
                        Ok(WriteOutcome::Committed(checked_receipt(&begin, receipt)?))
                    }
                    CloudLogAnswer::BundleConflict => bundle_conflict(&begin),
                    CloudLogAnswer::Upload { .. } => Ok(WriteOutcome::Pending),
                }
            }
        }
    }

    async fn put_proof(
        &self,
        begin: &WriteBegin,
        scope: &str,
        bytes: &[u8],
        digest: &[u8],
    ) -> Result<WriteOutcome, String> {
        let proof = self.proof.as_ref().ok_or("missing direct R2 proof scope")?;
        match self.call(WRITE_BEGIN_PATH, scope, begin).await? {
            WriteBeginAnswer::Committed { receipt } => {
                return Ok(WriteOutcome::Committed(checked_receipt(begin, receipt)?))
            }
            WriteBeginAnswer::BundleConflict => return bundle_conflict(begin),
            WriteBeginAnswer::Upload { upload } => {
                relay_transfer::validate_presigned_url(self.admission.relay.as_str(), &upload.url)?;
                proof.check(&upload, begin, digest)?;
                self.send_proof_put(upload, bytes).await?;
            }
        }
        let commit = WriteCommit {
            owner_locator: begin.owner_locator.clone(),
            target: begin.target.clone(),
            upload_id: begin.upload_id.clone(),
        };
        match self.call(WRITE_COMMIT_PATH, scope, &commit).await? {
            WriteCommitAnswer::Committed { receipt } => {
                Ok(WriteOutcome::Committed(checked_receipt(begin, receipt)?))
            }
            WriteCommitAnswer::Pending => Ok(WriteOutcome::Pending),
            WriteCommitAnswer::Conflict => Ok(WriteOutcome::CloneConflict),
        }
    }

    /// Upload one sealed discovery fact as immutable evidence.
    pub(in crate::log_sync) async fn publish_fact(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
    ) -> Result<(), String> {
        let event_id = hex_lower(&Sha256::digest(sealed));
        let target = WriteTarget::Evidence {
            database_id: database.to_owned(),
            event_id: event_id.clone(),
            fact: kind,
        };
        self.put_exact(target, WriteCondition::CreateOnly, &event_id, sealed)
            .await?
            .into_receipt()?;
        Ok(())
    }

    /// Wait for the service to publish this exact fact in its discovery directory.
    pub(in crate::log_sync) async fn wait_fact(
        &self,
        read: &DirectRead,
        database: &str,
        kind: &AnnouncementKind,
        sealed: &[u8],
    ) -> Result<(), String> {
        let key = match kind {
            AnnouncementKind::Register { .. } => ObjectKey::streams(&self.owner_locator, database)?,
            AnnouncementKind::Snapshot { .. } => ObjectKey::latest(&self.owner_locator, database)?,
            AnnouncementKind::Inventory => ObjectKey::owner_inventory(&self.owner_locator)?,
        };
        let event_id = hex_lower(&Sha256::digest(sealed));
        let wait = async {
            let mut delay = Duration::from_secs(1);
            loop {
                if let Fetch::Found(data) = read.get(&key, DIRECTORY_LIMIT).await? {
                    if super::lookup::is_directory(&data.bytes) {
                        let directory = Directory::parse(&data.bytes)?;
                        for fact in directory.entries {
                            if fact.event_id == event_id
                                && &fact.kind == kind
                                && fact.evidence()? == sealed
                            {
                                return Ok(());
                            }
                        }
                    }
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(10));
            }
        };
        tokio::time::timeout(Duration::from_secs(180), wait)
            .await
            .map_err(|_| "direct R2 discovery publication is still pending".to_owned())?
    }

    async fn call<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
    ) -> Result<A, String> {
        self.admission.call(path, scope, payload).await
    }

    async fn send_upload(&self, upload: &Upload, bytes: &[u8]) -> Result<Option<String>, String> {
        let headers = relay_transfer::presigned_headers(&upload.headers, true)?;
        super::metrics::record(super::metrics::Event::Put);
        // The same DNS resolver and no-redirect client used for blob uploads guard this PUT.
        let mut request = self
            .transfer
            .put(&upload.url)
            .header(reqwest::header::CONTENT_LENGTH, bytes.len())
            .timeout(Duration::from_secs(300))
            .body(bytes.to_vec());
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let Ok(response) = request.send().await else {
            return Ok(None);
        };
        if !response.status().is_success() {
            return Ok(None);
        }
        Ok(response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty() && v.len() <= 256)
            .map(str::to_owned))
    }

    async fn send_proof_put(&self, upload: Upload, bytes: &[u8]) -> Result<(), String> {
        let headers = relay_transfer::presigned_headers(&upload.headers, true)?;
        let source = UploadSource::Bytes(Arc::from(bytes));
        super::metrics::record(super::metrics::Event::Put);
        let _ = relay_transfer::put_presigned(
            &self.transfer,
            &upload.url,
            &headers,
            &source,
            bytes.len() as u64,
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

fn checked_receipt(begin: &WriteBegin, receipt: WriteReceipt) -> Result<WriteReceipt, String> {
    if receipt.bytes != begin.bytes || receipt.blob_id != begin.blob_id || receipt.etag.is_empty() {
        return Err("direct R2 receipt does not match the staged bytes".into());
    }
    Ok(receipt)
}

fn bundle_conflict(begin: &WriteBegin) -> Result<WriteOutcome, String> {
    if !matches!(&begin.target, WriteTarget::Bundle { .. }) {
        return Err("direct R2 bundle conflict on a non-bundle target".into());
    }
    Ok(WriteOutcome::CloneConflict)
}
