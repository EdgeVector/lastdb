//! Private 0600 persistence of unexpired 5-minute presigned upload URLs across retries.

use std::path::{Path, PathBuf};

use encrypted_mailbox::ObjectAddress;
use lastdb_cloud_api::mailbox::{MailboxUploadResponse, PRESIGN_TTL_SECONDS};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize as _, Zeroizing};

use super::super::MailboxError;
use super::store::{read_store_file, remove_store_file, write_store_file, OWNER_DIR, REQUEST_DIR};

/// Safety margin before a 5-minute presigned URL expires.
const PRESIGN_REUSE_MARGIN_MS: u64 = 30_000;

#[derive(Serialize, Deserialize)]
struct PendingUploadFile {
    expires_at_ms: u64,
    response: MailboxUploadResponse,
}

impl Drop for PendingUploadFile {
    fn drop(&mut self) {
        self.response.url.zeroize();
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
    load_pending_upload(&owner_upload_path(home, address), now_ms)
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
    load_pending_upload(&request_upload_path(home, address), now_ms)
}

/// Remove a persisted presigned upload for the joiner's request.
pub fn clear_request_upload(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    remove_store_file(&request_upload_path(home, address))
}

pub(super) fn owner_upload_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(OWNER_DIR)
        .join(format!("{}.upload", address.hex()))
}

fn request_upload_path(home: &Path, address: &ObjectAddress) -> PathBuf {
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
        response: response.clone(),
    };
    let bytes = Zeroizing::new(
        serde_json::to_vec(&record).map_err(|_| MailboxError::Contract("upload.response"))?,
    );
    write_store_file(path, &bytes)
}

fn load_pending_upload(
    path: &Path,
    now_ms: u64,
) -> Result<Option<MailboxUploadResponse>, MailboxError> {
    let Some(bytes) = read_store_file(path)?.map(Zeroizing::new) else {
        return Ok(None);
    };
    let Ok(mut record) = serde_json::from_slice::<PendingUploadFile>(&bytes) else {
        let _ = remove_store_file(path);
        return Ok(None);
    };
    if now_ms == 0 || now_ms >= record.expires_at_ms {
        let _ = remove_store_file(path);
        return Ok(None);
    }
    let out = MailboxUploadResponse {
        url: std::mem::take(&mut record.response.url),
        expires_in_seconds: record.response.expires_in_seconds,
        key: std::mem::take(&mut record.response.key),
    };
    Ok(Some(out))
}
