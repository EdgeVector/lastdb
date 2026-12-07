//! Crash-safe invite request spend, response polling, and owner join upload.

use std::path::Path;
use std::time::Duration;

use app_identity_crypto::SigningKey;
use encrypted_mailbox::{
    invite_request_address, invite_response_address, AcceptedInviteJoin, InviteToken,
    ObjectAddress, ObjectKind, Signed,
};

use crate::profile::endpoints::Environment;

use super::super::{
    complete_presigned_upload, fetch_public, presign_invite_upload, MailboxClient, MailboxError,
};
use super::join::{open_join, seal_join, JoinMaterial};
use super::pending_upload::{
    clear_owner_upload, clear_request_upload, has_request_presigned, load_owner_upload,
    load_request_upload, mark_request_presigned, save_owner_upload, save_request_upload,
};
use super::poll::joiner_wait_secs;
use super::request::retry_decision;
use super::store::{
    finish_owner, finish_request, load_owner_join, load_request, save_owner_join, OpenInvite,
};

const NEGATIVE_CACHE_RETRY_SECS: [u64; 4] = [2, 5, 10, 15];

/// Inputs for persisting and uploading the owner's sealed join response.
pub struct OwnerJoinUpload<'a> {
    /// Owner home directory.
    pub home: &'a Path,
    /// Authenticated paid mailbox client.
    pub client: &'a MailboxClient,
    /// Open invite being answered.
    pub invite: &'a OpenInvite,
    /// Owner Ed25519 signing key.
    pub key: &'a SigningKey,
    /// Signed grant and content read key material.
    pub material: &'a JoinMaterial<'a>,
}

/// Persist the sealed join before uploading, reuse any unexpired presigned URL,
/// and complete cleanly on `WriteOnce` (`409` or `412`) when the store already holds it.
pub async fn upload_owner_join(upload: &OwnerJoinUpload<'_>) -> Result<(), MailboxError> {
    let object = if let Some(saved) = load_owner_join(upload.home, &upload.invite.address)? {
        saved
    } else {
        let sealed = seal_join(upload.key, &upload.invite.token, upload.material)?;
        save_owner_join(upload.home, &upload.invite.address, &sealed)?;
        sealed
    };
    let check_now_ms = wall_clock_ms()?;
    if let Some(cached) = load_owner_upload(upload.home, &upload.invite.address, check_now_ms)? {
        match upload.client.put_presigned(&object, &cached).await {
            Ok(_) => return finish_owner(upload.home, &upload.invite.address),
            Err(MailboxError::WriteOnce) => {
                return recover_owner_write_once(upload, &object, false).await;
            }
            Err(MailboxError::Status(403)) => {
                let _ = clear_owner_upload(upload.home, &upload.invite.address);
            }
            Err(err) => return Err(err),
        }
    }
    let presign_now_ms = wall_clock_ms()?;
    let presigned = match upload.client.presign_upload(&object).await {
        Ok(presigned) => presigned,
        Err(MailboxError::WriteOnce) => {
            return recover_owner_write_once(upload, &object, true).await;
        }
        Err(err) => return Err(err),
    };
    save_owner_upload(
        upload.home,
        &upload.invite.address,
        presign_now_ms,
        &presigned,
    )?;
    match upload.client.put_presigned(&object, &presigned).await {
        Ok(_) => finish_owner(upload.home, &upload.invite.address),
        Err(MailboxError::WriteOnce) => recover_owner_write_once(upload, &object, false).await,
        Err(err) => Err(err),
    }
}

async fn recover_owner_write_once(
    upload: &OwnerJoinUpload<'_>,
    object: &[u8],
    from_presign: bool,
) -> Result<(), MailboxError> {
    let _ = clear_owner_upload(upload.home, &upload.invite.address);
    let response_addr = invite_response_address(upload.invite.token.body.invite_secret.as_bytes());
    let mut remote = upload
        .client
        .fetch(ObjectKind::Mailbox, &response_addr)
        .await?;
    if remote.is_none() {
        for secs in NEGATIVE_CACHE_RETRY_SECS {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            remote = upload
                .client
                .fetch(ObjectKind::Mailbox, &response_addr)
                .await?;
            if remote.is_some() {
                break;
            }
        }
    }
    let Some(remote) = remote else {
        if from_presign {
            let database = upload.invite.token.body.database_id.to_hex();
            tracing::warn!(
                target: "lastdb_node::mailbox",
                address = %upload.invite.address,
                database = %database,
                "mailbox invite response upload window expired before delivery completed; retiring open invite (create a new invite)"
            );
            let _ = finish_owner(upload.home, &upload.invite.address);
            return Err(MailboxError::UploadWindowExpired);
        }
        return Err(MailboxError::WriteOnce);
    };
    if let Err(err) = retry_decision(object, &remote) {
        let _ = finish_owner(upload.home, &upload.invite.address);
        Err(err)
    } else {
        finish_owner(upload.home, &upload.invite.address)
    }
}

/// Spend the single-use invite voucher (reusing any unexpired presigned URL on retry)
/// and verify any pre-existing upload at `m/<request_address>`.
pub async fn spend_request(
    home: &Path,
    env: Environment,
    token: &Signed<InviteToken>,
    object: &[u8],
    now_ms: u64,
) -> Result<(), MailboxError> {
    if now_ms == 0 || now_ms >= token.body.ends_at_ms.get() {
        return Err(MailboxError::Expired);
    }
    let address = invite_request_address(token.body.invite_secret.as_bytes());
    let check_now_ms = wall_clock_ms()?;
    let mut was_presigned = has_request_presigned(home, &address);
    if was_presigned {
        let _ = mark_request_presigned(home, &address, check_now_ms);
    }
    if let Some(cached) = load_request_upload(home, &address, check_now_ms)? {
        was_presigned = true;
        match complete_presigned_upload(object, &cached).await {
            Ok(_) => return clear_request_upload(home, &address),
            Err(MailboxError::WriteOnce) => {
                let _ = clear_request_upload(home, &address);
                return verify_remote_request(
                    home,
                    env,
                    &address,
                    true,
                    false,
                    MailboxError::WriteOnce,
                )
                .await;
            }
            Err(MailboxError::Status(403)) => {
                let _ = clear_request_upload(home, &address);
            }
            Err(err) => return Err(err),
        }
    }
    let presign_now_ms = wall_clock_ms()?;
    if presign_now_ms >= token.body.ends_at_ms.get() {
        return Err(MailboxError::Expired);
    }
    let voucher = zeroize::Zeroizing::new(token.body.voucher.to_hex());
    match presign_invite_upload(env, &voucher, object).await {
        Ok(presigned) => {
            save_request_upload(home, &address, presign_now_ms, &presigned)?;
            match complete_presigned_upload(object, &presigned).await {
                Ok(_) => clear_request_upload(home, &address),
                Err(MailboxError::WriteOnce) => {
                    let _ = clear_request_upload(home, &address);
                    verify_remote_request(home, env, &address, true, false, MailboxError::WriteOnce)
                        .await
                }
                Err(err) => Err(err),
            }
        }
        Err(err @ (MailboxError::WriteOnce | MailboxError::Status(403))) => {
            verify_remote_request(home, env, &address, was_presigned, true, err).await
        }
        Err(err) => Err(err),
    }
}

async fn verify_remote_request(
    home: &Path,
    env: Environment,
    address: &ObjectAddress,
    was_presigned: bool,
    from_presign: bool,
    fallback: MailboxError,
) -> Result<(), MailboxError> {
    let stored = load_request(home, address)?.ok_or(MailboxError::Configuration("invite.store"))?;
    let mut remote = fetch_public(env, ObjectKind::Mailbox, address).await?;
    if remote.is_none() && (was_presigned || fallback == MailboxError::WriteOnce) {
        for secs in NEGATIVE_CACHE_RETRY_SECS {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            remote = fetch_public(env, ObjectKind::Mailbox, address).await?;
            if remote.is_some() {
                break;
            }
        }
    }
    let Some(remote) = remote else {
        if from_presign {
            let _ = finish_request(home, address);
            return if was_presigned {
                Err(MailboxError::UploadWindowExpired)
            } else {
                Err(MailboxError::VoucherRejected)
            };
        }
        return Err(fallback);
    };
    match retry_decision(&stored, &remote) {
        Ok(_) => {
            let _ = clear_request_upload(home, address);
            Ok(())
        }
        Err(err) => {
            let _ = finish_request(home, address);
            Err(err)
        }
    }
}

fn wall_clock_ms() -> Result<u64, MailboxError> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| MailboxError::Configuration("clock"))?;
    let ms =
        u64::try_from(elapsed.as_millis()).map_err(|_| MailboxError::Configuration("clock"))?;
    if ms == 0 {
        return Err(MailboxError::Configuration("clock"));
    }
    Ok(ms)
}

/// Poll `m/<response_address>` with backoff until `ends_at_ms`, retrying transient errors.
pub async fn poll_join_response(
    env: Environment,
    key: &SigningKey,
    token: &Signed<InviteToken>,
    now_fn: impl Fn() -> Result<u64, MailboxError>,
) -> Result<(Vec<u8>, AcceptedInviteJoin), MailboxError> {
    let address = invite_response_address(token.body.invite_secret.as_bytes());
    let ends_at = token.body.ends_at_ms.get();
    let mut step = 0u32;
    loop {
        let now = now_fn()?;
        if now >= ends_at {
            return Err(MailboxError::Expired);
        }
        let wait = Duration::from_secs(joiner_wait_secs(step))
            .min(Duration::from_millis(ends_at.saturating_sub(now)));
        tokio::time::sleep(wait).await;
        step = step.saturating_add(1);
        let now = now_fn()?;
        if now >= ends_at {
            return Err(MailboxError::Expired);
        }
        match fetch_public(env, ObjectKind::Mailbox, &address).await {
            Ok(Some(object)) => {
                let opened = open_join(&object, key, token, now)?;
                return Ok((object, opened));
            }
            Ok(None) => {}
            Err(err) if err.is_transient() => {}
            Err(err) => return Err(err),
        }
    }
}
