//! Private 0600 persistence of unexpired 5-minute presigned upload URLs across retries.

use std::path::{Path, PathBuf};

use encrypted_mailbox::ObjectAddress;
use exemem_cloud_api::mailbox::{MailboxUploadResponse, PRESIGN_TTL_SECONDS};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize as _, Zeroizing};

use super::super::MailboxError;
use super::store::{read_store_file, remove_store_file, write_store_file, OWNER_DIR, REQUEST_DIR};

/// Safety margin before a 5-minute presigned URL expires.
const PRESIGN_REUSE_MARGIN_MS: u64 = 30_000;

#[derive(Serialize, Deserialize)]
struct PendingUploadFile {
    expires_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response: Option<MailboxUploadResponse>,
}

impl Drop for PendingUploadFile {
    fn drop(&mut self) {
        if let Some(resp) = &mut self.response {
            resp.url.zeroize();
        }
    }
}

/// Save an unexpired presigned upload for the owner's join response.
pub fn save_owner_upload(
    home: &Path,
    address: &ObjectAddress,
    now_ms: u64,
    response: &MailboxUploadResponse,
) -> Result<(), MailboxError> {
    save_pending_upload(&owner_upload_path(home, address), now_ms, response)
}

/// Load an unexpired presigned upload for the owner's join response.
pub fn load_owner_upload(
    home: &Path,
    address: &ObjectAddress,
    now_ms: u64,
) -> Result<Option<MailboxUploadResponse>, MailboxError> {
    load_pending_upload(&owner_upload_path(home, address), now_ms, false)
}

/// Remove a persisted presigned upload for the owner's join response.
pub fn clear_owner_upload(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    remove_store_file(&owner_upload_path(home, address))
}

/// Save an unexpired presigned upload for the joiner's spent voucher request.
pub fn save_request_upload(
    home: &Path,
    address: &ObjectAddress,
    now_ms: u64,
    response: &MailboxUploadResponse,
) -> Result<(), MailboxError> {
    save_pending_upload(&request_upload_path(home, address), now_ms, response)
}

/// Load an unexpired presigned upload for the joiner's spent voucher request.
pub fn load_request_upload(
    home: &Path,
    address: &ObjectAddress,
    now_ms: u64,
) -> Result<Option<MailboxUploadResponse>, MailboxError> {
    load_pending_upload(&request_upload_path(home, address), now_ms, true)
}

/// Remove a persisted presigned upload for the joiner's request.
pub fn clear_request_upload(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    remove_store_file(&request_upload_path(home, address))
}

/// Scrub the sensitive presigned URL from a joiner's `.upload` state while retaining
/// proof that `presign_invite_upload` succeeded on this home until the request finishes.
pub(super) fn retire_request_upload_url(
    home: &Path,
    address: &ObjectAddress,
) -> Result<(), MailboxError> {
    let req_file = home.join(REQUEST_DIR).join(address.hex());
    let upload_file = request_upload_path(home, address);
    if !std::fs::symlink_metadata(req_file).is_ok_and(|meta| meta.is_file()) {
        return remove_store_file(&upload_file);
    }
    write_scrubbed_upload(&upload_file)
}

/// True when `presign_invite_upload` previously succeeded for `address` on `home`.
pub(super) fn has_request_presigned(home: &Path, address: &ObjectAddress) -> bool {
    let Ok(Some(bytes)) = read_store_file(&request_upload_path(home, address)) else {
        return false;
    };
    let bytes = Zeroizing::new(bytes);
    serde_json::from_slice::<PendingUploadFile>(&bytes).is_ok()
}

pub(super) fn sweep_owner_upload_file(path: &Path, now_ms: u64) {
    let bytes = match read_store_file(path) {
        Ok(Some(bytes)) => Zeroizing::new(bytes),
        Ok(None) => return,
        Err(_) => {
            let _ = remove_store_file(path);
            return;
        }
    };
    let keep = serde_json::from_slice::<PendingUploadFile>(&bytes)
        .is_ok_and(|record| record.response.is_some() && now_ms < record.expires_at_ms);
    if !keep {
        let _ = remove_store_file(path);
    }
}

pub(super) fn sweep_request_upload_file(path: &Path, request_exists: bool, now_ms: u64) {
    if !request_exists {
        let _ = remove_store_file(path);
        return;
    }
    let bytes = match read_store_file(path) {
        Ok(Some(bytes)) => Zeroizing::new(bytes),
        Ok(None) => return,
        Err(_) => {
            let _ = remove_store_file(path);
            return;
        }
    };
    let Ok(record) = serde_json::from_slice::<PendingUploadFile>(&bytes) else {
        let _ = remove_store_file(path);
        return;
    };
    if record.response.is_some() && now_ms >= record.expires_at_ms {
        let _ = write_scrubbed_upload(path);
    }
}

pub(super) fn owner_upload_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(OWNER_DIR)
        .join(format!("{}.upload", address.hex()))
}

pub(super) fn request_upload_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(REQUEST_DIR)
        .join(format!("{}.upload", address.hex()))
}

fn save_pending_upload(
    path: &Path,
    now_ms: u64,
    response: &MailboxUploadResponse,
) -> Result<(), MailboxError> {
    let window_ms = PRESIGN_TTL_SECONDS
        .saturating_mul(1_000)
        .saturating_sub(PRESIGN_REUSE_MARGIN_MS);
    let record = PendingUploadFile {
        expires_at_ms: now_ms.saturating_add(window_ms),
        response: Some(response.clone()),
    };
    let bytes = Zeroizing::new(
        serde_json::to_vec(&record).map_err(|_| MailboxError::Contract("upload.response"))?,
    );
    write_store_file(path, &bytes)
}

fn write_scrubbed_upload(path: &Path) -> Result<(), MailboxError> {
    let record = PendingUploadFile {
        expires_at_ms: 0,
        response: None,
    };
    let bytes =
        serde_json::to_vec(&record).map_err(|_| MailboxError::Contract("upload.response"))?;
    write_store_file(path, &bytes)
}

fn load_pending_upload(
    path: &Path,
    now_ms: u64,
    retain_scrubbed: bool,
) -> Result<Option<MailboxUploadResponse>, MailboxError> {
    let Some(bytes) = read_store_file(path)?.map(Zeroizing::new) else {
        return Ok(None);
    };
    let Ok(mut record) = serde_json::from_slice::<PendingUploadFile>(&bytes) else {
        let _ = remove_store_file(path);
        return Ok(None);
    };
    let Some(mut response) = record.response.take() else {
        if !retain_scrubbed {
            let _ = remove_store_file(path);
        }
        return Ok(None);
    };
    if now_ms == 0 || now_ms >= record.expires_at_ms {
        response.url.zeroize();
        if retain_scrubbed {
            let _ = write_scrubbed_upload(path);
        } else {
            let _ = remove_store_file(path);
        }
        return Ok(None);
    }
    let out = MailboxUploadResponse {
        url: std::mem::take(&mut response.url),
        expires_in_seconds: response.expires_in_seconds,
        key: std::mem::take(&mut response.key),
    };
    Ok(Some(out))
}
