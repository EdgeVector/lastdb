//! Exact encrypted PUTs authorized by the signed cloud-log admission route.

use std::sync::Arc;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cloud_log_storage::{
    directory::AnnouncementKind,
    legacy_proof::{
        WriteBeginAnswer, WriteCommit, WriteCommitAnswer, WRITE_BEGIN_PATH, WRITE_COMMIT_PATH,
    },
    CloudLogAnswer, CloudLogPut, WriteBegin, WriteCondition, WriteReceipt, WriteTarget,
    CLOUD_LOG_PUT_PATH,
};
use relay_protocol::Upload;
use relay_transfer::UploadSource;
use reqwest::Url;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::PreparedBundle;

mod admission;
mod qualification;

/// The result of an exact PUT. Directory publication remains server-owned.
#[derive(Clone, Debug)]
pub enum WriteOutcome {
    /// The server has verified and published the object.
    Committed(WriteReceipt),
    /// The server has not yet confirmed this exact lease. Retry identical bytes.
    Pending,
    /// Another object occupies the create-only key. Preserve the staged work.
    CloneConflict,
}

impl WriteOutcome {
    /// Return the server's receipt after it verifies the stored object.
    ///
    /// # Errors
    /// Reports pending confirmation or a same-stream clone collision.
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

    /// Configure the signed admission origin for an owner (locator from the signing key).
    ///
    /// # Errors
    /// Refuses a malformed endpoint or client configuration.
    pub fn new(relay: &str, signing_key: SigningKey) -> Result<Self, String> {
        let owner_locator = cloud_log_storage::owner_locator(&signing_key.to_bytes());
        Self::with_owner_locator(relay, signing_key, owner_locator)
    }

    /// Member writer: signs as this device, puts under the owner's locator.
    ///
    /// # Errors
    /// Refuses a malformed locator, endpoint, or client configuration.
    pub fn for_owner_locator(
        relay: &str,
        signing_key: SigningKey,
        owner_locator: String,
    ) -> Result<Self, String> {
        cloud_log_storage::ObjectKey::owner_inventory(&owner_locator)?;
        Self::with_owner_locator(relay, signing_key, owner_locator)
    }

    fn with_owner_locator(
        relay: &str,
        signing_key: SigningKey,
        owner_locator: String,
    ) -> Result<Self, String> {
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

    /// Upload a staged Bundle or Proposal without allowing a different object key.
    ///
    /// # Errors
    /// Refuses a mismatched target or transport failure.
    pub async fn put_bundle(
        &self,
        target: WriteTarget,
        pending: &PreparedBundle,
    ) -> Result<WriteOutcome, String> {
        if !target.is_bundle_file() || target.key(&self.owner_locator)? != pending.object {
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
        self.put_exact_with_grant(target, condition, upload_id, bytes, None)
            .await
    }

    async fn put_exact_with_grant(
        &self,
        target: WriteTarget,
        condition: WriteCondition,
        upload_id: &str,
        bytes: &[u8],
        grant_registration: Option<cloud_log_storage::GrantRegistration>,
    ) -> Result<WriteOutcome, String> {
        let digest = Sha256::digest(bytes);
        let begin = WriteBegin {
            owner_locator: self.owner_locator.clone(),
            target,
            upload_id: upload_id.to_owned(),
            bytes: bytes.len() as u64,
            blob_id: hex_lower(&digest),
            condition,
            grant_registration,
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
            grant_registration: begin.grant_registration.clone(),
            drops: None,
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
                qualification::validate_lease(&url, &upload, &begin, &STANDARD.encode(digest))?;
                let headers = relay_transfer::presigned_headers(&upload.headers, true)?;
                // A successful or ambiguous PUT must be confirmed by the server.
                // Signing the identical request again supplies a fresh nonce.
                let uploaded = self.send_put(&upload.url, &headers, bytes).await;
                super::metrics::trace::put(&begin, &url, uploaded.is_ok());
                match self
                    .admission
                    .call(CLOUD_LOG_PUT_PATH, scope, &put, true)
                    .await
                {
                    Ok(CloudLogAnswer::Committed { receipt }) => {
                        Ok(WriteOutcome::Committed(checked_receipt(&begin, receipt)?))
                    }
                    Ok(CloudLogAnswer::BundleConflict) => bundle_conflict(&begin),
                    Ok(CloudLogAnswer::Upload { .. }) => {
                        uploaded?;
                        Ok(WriteOutcome::Pending)
                    }
                    Err(error) => Err(uploaded.err().unwrap_or(error)),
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
        let uploaded = match self.call(WRITE_BEGIN_PATH, scope, begin).await? {
            WriteBeginAnswer::Committed { receipt } => {
                return Ok(WriteOutcome::Committed(checked_receipt(begin, receipt)?))
            }
            WriteBeginAnswer::BundleConflict => return bundle_conflict(begin),
            WriteBeginAnswer::Upload { upload } => {
                relay_transfer::validate_presigned_url(self.admission.relay.as_str(), &upload.url)?;
                proof.check(&upload, begin, digest)?;
                let headers = relay_transfer::presigned_headers(&upload.headers, true)?;
                self.send_put(&upload.url, &headers, bytes).await
            }
        };
        let commit = WriteCommit {
            owner_locator: begin.owner_locator.clone(),
            target: begin.target.clone(),
            upload_id: begin.upload_id.clone(),
        };
        match self.call(WRITE_COMMIT_PATH, scope, &commit).await {
            Ok(WriteCommitAnswer::Committed { receipt }) => {
                Ok(WriteOutcome::Committed(checked_receipt(begin, receipt)?))
            }
            Ok(WriteCommitAnswer::Pending) => {
                uploaded?;
                Ok(WriteOutcome::Pending)
            }
            Ok(WriteCommitAnswer::Conflict) => Ok(WriteOutcome::CloneConflict),
            Err(error) => Err(uploaded.err().unwrap_or(error)),
        }
    }

    /// Submit a signed inventory announcement. The service checks its revision
    /// and conditionally replaces the owner discovery directory.
    pub(super) async fn publish_inventory(
        &self,
        announcement: &cloud_log_storage::directory::Announcement,
    ) -> Result<(), String> {
        if !matches!(announcement.kind, AnnouncementKind::Inventory { .. })
            || announcement.owner_locator != self.owner_locator
            || announcement.database_id != self.owner_locator
        {
            return Err("direct R2 inventory announcement belongs to another scope".into());
        }
        announcement.validate(&self.owner_locator)?;
        let sealed = announcement.evidence()?;
        match self
            .call(CLOUD_LOG_PUT_PATH, &self.owner_locator, announcement)
            .await?
        {
            CloudLogAnswer::Committed { receipt }
                if receipt.bytes == sealed.len() as u64
                    && receipt.blob_id == announcement.event_id
                    && !receipt.etag.is_empty() =>
            {
                Ok(())
            }
            CloudLogAnswer::Committed { .. } => {
                Err("direct R2 receipt does not match the staged inventory".into())
            }
            CloudLogAnswer::Upload { .. } | CloudLogAnswer::BundleConflict => {
                Err("direct R2 service did not confirm the inventory announcement".into())
            }
        }
    }

    /// Upload one sealed discovery fact as immutable evidence.
    pub(in crate::log_sync) async fn publish_fact(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
    ) -> Result<(), String> {
        self.publish_fact_with_grant(database, kind, sealed, None)
            .await
    }

    /// Upload sealed discovery evidence, optionally carrying a plaintext grant index.
    pub(in crate::log_sync) async fn publish_fact_with_grant(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
        grant_registration: Option<cloud_log_storage::GrantRegistration>,
    ) -> Result<(), String> {
        let event_id = hex_lower(&Sha256::digest(sealed));
        let target = WriteTarget::Evidence {
            database_id: database.to_owned(),
            event_id: event_id.clone(),
            fact: kind,
        };
        self.put_exact_with_grant(
            target,
            WriteCondition::CreateOnly,
            &event_id,
            sealed,
            grant_registration,
        )
        .await?
        .into_receipt()?;
        Ok(())
    }

    async fn call<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
    ) -> Result<A, String> {
        self.admission.call(path, scope, payload, false).await
    }

    async fn send_put(
        &self,
        url: &str,
        headers: &[(reqwest::header::HeaderName, reqwest::header::HeaderValue)],
        bytes: &[u8],
    ) -> Result<(), String> {
        let source = UploadSource::Bytes(Arc::from(bytes));
        super::metrics::record(super::metrics::Event::Put);
        let uploaded = relay_transfer::put_presigned(
            &self.transfer,
            url,
            headers,
            &source,
            bytes.len() as u64,
            &|_, _| {},
        )
        .await
        .map_err(|failed| failed.message)?;
        let status = uploaded.status;
        if status.is_redirection() {
            return Err(format!(
                "direct R2 upload unexpected redirect HTTP {status}"
            ));
        }
        relay_transfer::validate_presigned_url(self.admission.relay.as_str(), &uploaded.final_url)?;
        if !status.is_success() {
            return Err(format!("direct R2 upload HTTP {status}"));
        }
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
    if !begin.target.is_bundle_file() {
        return Err("direct R2 bundle conflict on a non-bundle target".into());
    }
    Ok(WriteOutcome::CloneConflict)
}
