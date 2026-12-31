//! Put, fetch, and delete one pairing object.
//!
//! The app mailbox client stays HTTPS. This module talks to loopback HTTP only
//! when `LASTDB_DEV_LOCAL_MAILBOX` names `http://127.0.0.1:<port>`. Otherwise it
//! uses the existing paid mailbox upload and public GET.

use std::path::Path;
use std::time::Duration;

use encrypted_mailbox::ObjectAddress;
use lastdb_cloud_api::mailbox::{MailboxUploadKind, MailboxUploadRequest, MailboxUploadResponse};
use reqwest::Url;
use sha2::{Digest, Sha256};

use super::{map_mailbox, LOCAL_MAILBOX};

pub(crate) async fn put(home: &Path, address: &ObjectAddress, object: &[u8]) -> Result<(), String> {
    if object.len() > encrypted_mailbox::MAX_MAILBOX_OBJECT_BYTES {
        return Err(super::SIZE_ERROR.into());
    }
    match local_origin()? {
        Some(origin) => local_put(&origin, address, object).await,
        None => cloud_put(home, address, object).await,
    }
}

pub(crate) async fn fetch(home: &Path, address: &ObjectAddress) -> Result<Vec<u8>, String> {
    match local_origin()? {
        Some(origin) => local_fetch(&origin, address).await,
        None => cloud_fetch(home, address).await,
    }
}

pub(crate) async fn delete(home: &Path, address: &ObjectAddress) -> Result<(), String> {
    match local_origin()? {
        Some(origin) => local_delete(&origin, address).await,
        None => cloud_delete(home, address).await,
    }
}

fn local_origin() -> Result<Option<Url>, String> {
    let Ok(raw) = std::env::var(LOCAL_MAILBOX) else {
        return Ok(None);
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let url = Url::parse(raw).map_err(|_| "LASTDB_DEV_LOCAL_MAILBOX is not a loopback URL")?;
    if url.scheme() != "http"
        || url.host_str() != Some("127.0.0.1")
        || url.port().is_none_or(|port| port == 0)
        || !url.username().is_empty()
        || url.password().is_some()
        || !(url.path().is_empty() || url.path() == "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("LASTDB_DEV_LOCAL_MAILBOX must be http://127.0.0.1:<port>".into());
    }
    Ok(Some(url))
}

fn http_client() -> Result<reqwest::Client, String> {
    // trace-egress: public — loopback pairing mailbox only; LASTDB_DEV_LOCAL_MAILBOX is 127.0.0.1.
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| "pairing mailbox transport failed".to_string())
}

async fn local_put(origin: &Url, address: &ObjectAddress, object: &[u8]) -> Result<(), String> {
    let sha = app_identity_crypto::hex_lower(&Sha256::digest(object));
    let request = MailboxUploadRequest {
        kind: MailboxUploadKind::Mailbox,
        address: address.hex(),
        size: u64::try_from(object.len()).map_err(|_| super::SIZE_ERROR.to_string())?,
        sha256: sha.clone(),
    };
    let http = http_client()?;
    let upload = origin
        .join(lastdb_cloud_api::mailbox::MAILBOX_UPLOAD_PATH)
        .map_err(|_| "pairing mailbox transport failed")?;
    let response = http
        .post(upload)
        .json(&request)
        .send()
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    if response.status() != 200 {
        return Err(format!(
            "pairing mailbox upload was refused: {}",
            response.status()
        ));
    }
    let raw_body = crate::cloud_backup_client::read_bounded_bytes(response, 16 * 1024)
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    let body: MailboxUploadResponse = serde_json::from_slice(&raw_body)
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    let put_url = require_loopback(&body.url)?;
    if body.key != address.mailbox_key() {
        return Err("pairing mailbox upload key does not match the code".into());
    }
    let checksum = relay_protocol::checksum_sha256_header(&sha)
        .ok_or_else(|| "pairing mailbox checksum failed".to_string())?;
    let stored = http
        .put(put_url)
        .header(reqwest::header::CONTENT_LENGTH, object.len())
        .header(relay_protocol::CHECKSUM_SHA256_HEADER, checksum)
        .header(reqwest::header::IF_NONE_MATCH, "*")
        .body(object.to_vec())
        .send()
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    if matches!(stored.status().as_u16(), 200 | 201 | 204) {
        Ok(())
    } else {
        Err(format!(
            "pairing mailbox store was refused: {}",
            stored.status()
        ))
    }
}

async fn local_fetch(origin: &Url, address: &ObjectAddress) -> Result<Vec<u8>, String> {
    let http = http_client()?;
    let url = object_url(origin, address)?;
    let response = http
        .get(url)
        .send()
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    if response.status().as_u16() == 404 {
        return Err(super::NOT_IN_MAILBOX.into());
    }
    if response.status() != 200 {
        return Err(format!(
            "pairing mailbox read was refused: {}",
            response.status()
        ));
    }
    crate::cloud_backup_client::read_bounded_bytes(
        response,
        encrypted_mailbox::MAX_MAILBOX_OBJECT_BYTES as u64,
    )
    .await
    .map_err(|error| match error {
        crate::cloud_backup_client::BackupTransportError::InvalidResponse(_) => {
            super::SIZE_ERROR.to_string()
        }
        _ => "pairing mailbox transport failed".to_string(),
    })
}

async fn local_delete(origin: &Url, address: &ObjectAddress) -> Result<(), String> {
    let http = http_client()?;
    let url = object_url(origin, address)?;
    let response = http
        .delete(url)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    if matches!(response.status().as_u16(), 200 | 204 | 404) {
        Ok(())
    } else {
        Err(format!(
            "pairing mailbox delete was refused: {}",
            response.status()
        ))
    }
}

fn object_url(origin: &Url, address: &ObjectAddress) -> Result<Url, String> {
    origin
        .join(&address.mailbox_key())
        .map_err(|_| "pairing mailbox transport failed".to_string())
}

fn require_loopback(raw: &str) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|_| "pairing mailbox upload URL is not loopback")?;
    if url.scheme() == "http"
        && url.host_str() == Some("127.0.0.1")
        && url.port().is_some_and(|port| port != 0)
    {
        Ok(url)
    } else {
        Err("pairing mailbox upload URL is not loopback".into())
    }
}

async fn cloud_put(home: &Path, address: &ObjectAddress, object: &[u8]) -> Result<(), String> {
    let client = cloud_client(home)?;
    let stored = client.upload(object).await.map_err(map_mailbox)?;
    if stored.key != address.mailbox_key() {
        return Err("pairing mailbox upload key does not match the code".into());
    }
    Ok(())
}

async fn cloud_fetch(home: &Path, address: &ObjectAddress) -> Result<Vec<u8>, String> {
    let env = mailbox_environment(home)?;
    crate::mailbox::fetch_public(env, encrypted_mailbox::ObjectKind::Mailbox, address)
        .await
        .map_err(map_mailbox)?
        .ok_or_else(|| super::NOT_IN_MAILBOX.to_string())
}

async fn cloud_delete(home: &Path, address: &ObjectAddress) -> Result<(), String> {
    let env = mailbox_environment(home)?;
    let raw_url =
        crate::mailbox::public_read_url(env, encrypted_mailbox::ObjectKind::Mailbox, address)
            .map_err(map_mailbox)?;
    let url = crate::cloud_backup_client::https(&raw_url)
        .map_err(|_| "pairing mailbox delete URL must use https".to_string())?;
    let http = crate::cloud_backup_client::build_shared_http_client()
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    let response = http
        .delete(url)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|_| "pairing mailbox transport failed".to_string())?;
    match response.status().as_u16() {
        200 | 204 | 404 => Ok(()),
        status @ (403 | 405) => {
            tracing::debug!(
                status,
                "pairing mailbox public endpoint refused DELETE; relying on TTL and local key deletion"
            );
            Ok(())
        }
        _ => Err(format!(
            "pairing mailbox delete was refused: {}",
            response.status()
        )),
    }
}

fn cloud_client(home: &Path) -> Result<crate::mailbox::MailboxClient, String> {
    let creds = credentials(home)?;
    crate::mailbox::MailboxClient::connect(creds.env, creds.api_key.as_str()).map_err(map_mailbox)
}

/// Public mailbox reads do not need the destination to be enrolled.
/// An explicit `LASTDB_ENV` wins. Saved credentials name the account's cloud.
/// A fresh home uses production, the same default as app mailbox fetch.
pub(super) fn mailbox_environment(
    home: &Path,
) -> Result<crate::profile::endpoints::Environment, String> {
    if let Some(env) = crate::profile::endpoints::Environment::explicit_from_env() {
        return Ok(env);
    }
    match crate::cloud::load_verified_cloud_credentials(home)? {
        Some(creds) => Ok(creds.env),
        None => Ok(crate::profile::endpoints::Environment::Prod),
    }
}

fn credentials(home: &Path) -> Result<crate::cloud::VerifiedHomeCredentials, String> {
    crate::cloud::load_verified_cloud_credentials(home)?
        .ok_or_else(|| "pairing needs LASTDB_DEV_LOCAL_MAILBOX or LastDB Cloud credentials".into())
}
