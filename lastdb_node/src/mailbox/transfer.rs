//! Paid upload, voucher registration, voucher upload, and public GET.

use encrypted_mailbox::{split_object, ObjectAddress, ObjectKind};
use lastdb_cloud_api::mailbox::{
    check_invite_upload, check_upload, check_voucher, upload_cap, MailboxInviteUploadRequest,
    MailboxUploadKind, MailboxUploadRequest, MailboxUploadResponse, MailboxVoucherRequest,
    MailboxVoucherResponse, MAILBOX_INVITE_UPLOAD_PATH, MAILBOX_UPLOAD_PATH, MAILBOX_VOUCHER_PATH,
    PRESIGN_TTL_SECONDS,
};
use lastdb_cloud_api::route::{MailboxInviteUploadRoute, MailboxUploadRoute, MailboxVoucherRoute};
use reqwest::Client;
use sha2::{Digest, Sha256};
use zeroize::{Zeroize as _, Zeroizing};

use crate::cloud_backup_client::build_shared_http_client;
use crate::profile::endpoints::{cloud_api_url_for, Environment};

use super::http::{classify_api, field_error, get_object, https_url, post_json, put_object};
use super::{contract_err, public_read_url, MailboxError};

/// Key, checksum, and size of an object that was stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObject {
    /// `m/<address>` or `d/<address>`.
    pub key: String,
    /// Lowercase hex SHA-256 of the stored bytes.
    pub sha256: String,
    /// Stored byte count.
    pub size: u64,
}

/// Paid mailbox client. App-facing callers enforce the `mailbox` permission.
pub struct MailboxClient {
    env: Environment,
    api_key: Zeroizing<String>,
    http: Client,
    transfer: Client,
}

impl std::fmt::Debug for MailboxClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MailboxClient")
    }
}

impl MailboxClient {
    /// Open a client for `env` using a bearer API key.
    pub fn connect(env: Environment, api_key: &str) -> Result<Self, MailboxError> {
        if !acceptable_key(api_key) {
            return Err(MailboxError::Configuration("api_key"));
        }
        Ok(Self {
            env,
            api_key: Zeroizing::new(api_key.to_owned()),
            http: http_client()?,
            transfer: transfer_client()?,
        })
    }

    /// `POST /mailbox/v5/upload`, returning the 5-minute presigned PUT metadata.
    pub async fn presign_upload(
        &self,
        object: &[u8],
    ) -> Result<MailboxUploadResponse, MailboxError> {
        let prepared = prepare(object)?;
        let request = MailboxUploadRequest {
            kind: prepared.kind,
            address: prepared.address.hex(),
            size: prepared.size,
            sha256: prepared.sha256,
        };
        check_upload(&request).map_err(field_error)?;
        presign::<MailboxUploadRoute>(
            &self.http,
            api_endpoint(self.env, MAILBOX_UPLOAD_PATH)?,
            Some(self.api_key.as_str()),
            &request,
            prepared.kind,
        )
        .await
    }

    /// PUT `object` to a previously presigned 5-minute upload URL.
    pub async fn put_presigned(
        &self,
        object: &[u8],
        response: &MailboxUploadResponse,
    ) -> Result<StoredObject, MailboxError> {
        let prepared = prepare(object)?;
        store(&self.transfer, &prepared, response, object).await
    }

    /// `POST /mailbox/v5/upload`, then PUT the object to the 5-minute URL.
    pub async fn upload(&self, object: &[u8]) -> Result<StoredObject, MailboxError> {
        let result = match self.presign_upload(object).await {
            Ok(response) => self.put_presigned(object, &response).await,
            Err(error) => Err(error),
        };
        confirm_upload(self.env, object, result).await
    }

    /// `POST /mailbox/v5/voucher`. LastDB Cloud stores the hash, not a raw voucher.
    pub async fn register_voucher(
        &self,
        request: &MailboxVoucherRequest,
        now_ms: u64,
    ) -> Result<MailboxVoucherResponse, MailboxError> {
        check_voucher(request, now_ms).map_err(field_error)?;
        let (status, body) = post_json(
            &self.http,
            api_endpoint(self.env, MAILBOX_VOUCHER_PATH)?,
            Some(self.api_key.as_str()),
            request,
        )
        .await?;
        if status != 200 {
            return Err(classify_api::<MailboxVoucherRoute>(None, status, &body));
        }
        lastdb_cloud_api::decode::decode_json_reply::<MailboxVoucherRoute>(status, &body)
            .map_err(|_| MailboxError::Contract("voucher.response"))
    }

    /// GET one object from the public host. HTTP 404 is `Ok(None)`.
    pub async fn fetch(
        &self,
        kind: ObjectKind,
        address: &ObjectAddress,
    ) -> Result<Option<Vec<u8>>, MailboxError> {
        read_public(&self.http, self.env, kind, address).await
    }
}

/// Request the 5-minute presigned PUT URL for an voucher upload, spending the single-use voucher.
pub async fn presign_voucher_upload(
    env: Environment,
    voucher: &str,
    object: &[u8],
) -> Result<MailboxUploadResponse, MailboxError> {
    let prepared = prepare(object)?;
    if prepared.kind != MailboxUploadKind::Mailbox {
        return Err(MailboxError::Contract("object.kind"));
    }
    let mut request = MailboxInviteUploadRequest {
        voucher: voucher.to_owned(),
        address: prepared.address.hex(),
        size: prepared.size,
        sha256: prepared.sha256,
    };
    if let Err(field) = check_invite_upload(&request) {
        request.voucher.zeroize();
        return Err(field_error(field));
    }
    let http = match http_client() {
        Ok(http) => http,
        Err(err) => {
            request.voucher.zeroize();
            return Err(err);
        }
    };
    let url = match api_endpoint(env, MAILBOX_INVITE_UPLOAD_PATH) {
        Ok(url) => url,
        Err(err) => {
            request.voucher.zeroize();
            return Err(err);
        }
    };
    let result =
        presign::<MailboxInviteUploadRoute>(&http, url, None, &request, MailboxUploadKind::Mailbox)
            .await;
    request.voucher.zeroize();
    result
}

/// Complete a presigned object PUT using the DNS-rebinding-guarded transfer client.
pub async fn complete_presigned_upload(
    object: &[u8],
    response: &MailboxUploadResponse,
) -> Result<StoredObject, MailboxError> {
    let prepared = prepare(object)?;
    let transfer = transfer_client()?;
    store(&transfer, &prepared, response, object).await
}

/// Voucher upload. The voucher replaces the account key. The object must be a mailbox object.
pub async fn voucher_upload(
    env: Environment,
    voucher: &str,
    object: &[u8],
) -> Result<StoredObject, MailboxError> {
    let result = match presign_voucher_upload(env, voucher, object).await {
        Ok(response) => complete_presigned_upload(object, &response).await,
        Err(error) => Err(error),
    };
    confirm_upload(env, object, result).await
}

/// A lost PUT reply is recoverable only when the immutable address holds exactly these bytes.
async fn confirm_upload(
    env: Environment,
    object: &[u8],
    result: Result<StoredObject, MailboxError>,
) -> Result<StoredObject, MailboxError> {
    if result != Err(MailboxError::WriteOnce) {
        return result;
    }
    let prepared = prepare(object)?;
    let kind = match prepared.kind {
        MailboxUploadKind::Mailbox => ObjectKind::Mailbox,
        MailboxUploadKind::DeliverObject => ObjectKind::DeliverObject,
    };
    let existing = read_public(&http_client()?, env, kind, &prepared.address).await?;
    let Some(existing) = existing else {
        // Public CDN negative caches can briefly outlive a successful immutable PUT.
        return Err(MailboxError::Transport);
    };
    if existing.as_slice() != object {
        return Err(MailboxError::WriteOnce);
    }
    Ok(StoredObject {
        key: match kind {
            ObjectKind::Mailbox => prepared.address.mailbox_key(),
            ObjectKind::DeliverObject => prepared.address.deliver_key(),
        },
        sha256: prepared.sha256,
        size: prepared.size,
    })
}

/// GET one object from the public host. HTTP 404 is `Ok(None)`.
pub async fn fetch_public(
    env: Environment,
    kind: ObjectKind,
    address: &ObjectAddress,
) -> Result<Option<Vec<u8>>, MailboxError> {
    read_public(&http_client()?, env, kind, address).await
}

struct Prepared {
    kind: MailboxUploadKind,
    address: ObjectAddress,
    sha256: String,
    size: u64,
}

fn prepare(object: &[u8]) -> Result<Prepared, MailboxError> {
    let sealed = split_object(object).map_err(contract_err)?;
    let kind = match sealed.header.kind {
        ObjectKind::Mailbox => MailboxUploadKind::Mailbox,
        ObjectKind::DeliverObject => MailboxUploadKind::DeliverObject,
    };
    let size = u64::try_from(object.len()).map_err(|_| MailboxError::SizeExceeded)?;
    if size == 0 || size > upload_cap(kind) {
        return Err(MailboxError::SizeExceeded);
    }
    Ok(Prepared {
        kind,
        address: sealed.header.address,
        sha256: app_identity_crypto::hex_lower(&Sha256::digest(object)),
        size,
    })
}

async fn presign<R: lastdb_cloud_api::route::Route<Reply = MailboxUploadResponse>>(
    http: &Client,
    url: reqwest::Url,
    api_key: Option<&str>,
    body: &impl serde::Serialize,
    kind: MailboxUploadKind,
) -> Result<MailboxUploadResponse, MailboxError> {
    let (status, bytes) = post_json(http, url, api_key, body).await?;
    if status != 200 {
        return Err(classify_api::<R>(Some(kind), status, &bytes));
    }
    lastdb_cloud_api::decode::decode_json_reply::<R>(status, &bytes)
        .map_err(|_| MailboxError::Contract("upload.response"))
}

async fn store(
    transfer: &Client,
    prepared: &Prepared,
    response: &MailboxUploadResponse,
    object: &[u8],
) -> Result<StoredObject, MailboxError> {
    let expected = match prepared.kind {
        MailboxUploadKind::Mailbox => prepared.address.mailbox_key(),
        MailboxUploadKind::DeliverObject => prepared.address.deliver_key(),
    };
    if response.key != expected
        || response.expires_in_seconds == 0
        || response.expires_in_seconds > PRESIGN_TTL_SECONDS
    {
        return Err(MailboxError::Contract("upload.response"));
    }
    relay_protocol::presigned::validate_presigned_url("", &response.url)
        .map_err(|_| MailboxError::Contract("upload.url"))?;
    let url = https_url(&response.url, MailboxError::Contract("upload.url"))?;
    put_object(transfer, url, prepared.kind, &prepared.sha256, object).await?;
    Ok(StoredObject {
        key: response.key.clone(),
        sha256: prepared.sha256.clone(),
        size: prepared.size,
    })
}

async fn read_public(
    http: &Client,
    env: Environment,
    kind: ObjectKind,
    address: &ObjectAddress,
) -> Result<Option<Vec<u8>>, MailboxError> {
    let raw = public_read_url(env, kind, address)?;
    let url = https_url(&raw, MailboxError::Configuration("read_url"))?;
    let upload_kind = match kind {
        ObjectKind::Mailbox => MailboxUploadKind::Mailbox,
        ObjectKind::DeliverObject => MailboxUploadKind::DeliverObject,
    };
    let max = u64::try_from(kind.max_bytes()).map_err(|_| MailboxError::SizeExceeded)?;
    get_object(http, url, upload_kind, max).await
}

fn api_endpoint(env: Environment, path: &str) -> Result<reqwest::Url, MailboxError> {
    let base = cloud_api_url_for(env).trim_end_matches('/');
    if base.is_empty() {
        return Err(super::empty_endpoint(env, "api_url"));
    }
    https_url(
        &format!("{base}{path}"),
        MailboxError::Configuration("api_url"),
    )
}

fn http_client() -> Result<Client, MailboxError> {
    build_shared_http_client().map_err(|_| MailboxError::Transport)
}

fn transfer_client() -> Result<Client, MailboxError> {
    relay_transfer::upload_client_with_resolver(Some(relay_transfer::dns_resolver("")))
        .map_err(|_| MailboxError::Transport)
}

fn acceptable_key(api_key: &str) -> bool {
    !api_key.is_empty()
        && api_key.len() <= 512
        && api_key.bytes().all(|byte| byte.is_ascii_graphic())
}
