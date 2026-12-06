//! Owner invite poll. It runs only when `LASTDB_MAILBOX=1`.
//!
//! Every 60 seconds it reads an open request, signs one grant on the signed
//! log, and uploads the join. The grant ends at the token end. There is no
//! revocation. Consent-code invites do not reach this task.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use encrypted_mailbox::ObjectKind;
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::host::Host;
use crate::log_sync::chain_grant::{self, GrantRequest};
use crate::mailbox::invite::{self, JoinMaterial, OpenInvite};
use crate::mailbox::{fetch_public, MailboxClient, MailboxError};

const MIN_PERIOD_MS: u64 = 1_000;

/// The owner poll when the mailbox flag is on. Otherwise no task.
pub(crate) fn background(
    host: Arc<Host>,
    shutdown: Arc<AtomicBool>,
) -> Option<(&'static str, JoinHandle<()>)> {
    crate::mailbox::enabled().then(|| ("mailbox invite", spawn(host, shutdown)))
}

fn spawn(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            while !shutdown.load(Ordering::Acquire) {
                pass(&host).await;
                sleep_until(&shutdown, Duration::from_secs(invite::OWNER_POLL_SECS)).await;
            }
        }
        .in_current_span(),
    )
}

async fn pass(host: &Host) {
    let open = match invite::list_open(&host.home) {
        Ok(open) => open,
        Err(error) => {
            tracing::warn!(target: "lastdbd::mailbox", %error, "invite list failed");
            return;
        }
    };
    for invite in open {
        if let Err(error) = one(host, &invite).await {
            tracing::warn!(
                target: "lastdbd::mailbox",
                address = %invite.address,
                %error,
                "invite poll did not finish"
            );
        }
    }
}

async fn one(host: &Host, invite: &OpenInvite) -> Result<(), MailboxError> {
    let now = chain_grant::now_ms();
    if now == 0 || now >= invite.token.body.ends_at_ms.get() {
        return invite::finish_owner(&host.home, &invite.address);
    }
    let Some(seed) = crate::offline_home::read_home_identity_seed(&host.home)
        .map_err(|_| MailboxError::Configuration("identity"))?
    else {
        return Err(MailboxError::Configuration("identity"));
    };
    let key = SigningKey::from_bytes(&*seed);
    let Some(object) = read_request(invite).await? else {
        return Ok(());
    };
    let accepted = match invite::open_request(&object, &key, &invite.token, now) {
        Ok(accepted) => accepted,
        Err(error) => return drop_bad_request(host, invite, error),
    };
    tracing::info!(
        target: "lastdbd::mailbox",
        address = %invite.address,
        joiner = %accepted.display_name,
        fingerprint = %accepted.fingerprint,
        "invite request accepted"
    );
    let (entry_hash, until_ms) = match &invite.grant {
        Some(grant) => grant.clone(),
        None => sign_grant(host, invite, accepted.joiner, now).await?,
    };
    let pending = PendingJoin {
        invite,
        key: &key,
        seed: &*seed,
        accepted: &accepted,
        entry_hash: &entry_hash,
        until_ms,
        now_ms: now,
    };
    upload_join(host, &pending).await
}

fn drop_bad_request(
    host: &Host,
    invite: &OpenInvite,
    error: MailboxError,
) -> Result<(), MailboxError> {
    match error {
        MailboxError::Transport | MailboxError::RateLimited | MailboxError::Status(_) => Err(error),
        _ => invite::finish_owner(&host.home, &invite.address),
    }
}

async fn read_request(invite: &OpenInvite) -> Result<Option<Vec<u8>>, MailboxError> {
    let env = crate::profile::endpoints::Environment::for_upgrade()
        .map_err(|_| MailboxError::Configuration("environment"))?;
    fetch_public(env, ObjectKind::Mailbox, &invite.address).await
}

async fn sign_grant(
    host: &Host,
    invite: &OpenInvite,
    joiner: encrypted_mailbox::NodeKey,
    now: u64,
) -> Result<(String, u64), MailboxError> {
    let ends = invite.token.body.ends_at_ms.get();
    let period = ends.saturating_sub(now);
    if period < MIN_PERIOD_MS {
        return Err(MailboxError::Expired);
    }
    let request = GrantRequest {
        grantee: mutation_log::Grantee::Member(joiner),
        role: invite.token.body.role,
        until_ms: Some(ends),
        period_ms: period.min(chain_grant::DEFAULT_PERIOD_MS),
        renew_until_ms: None,
    };
    let database = invite.token.body.database_id.to_hex();
    let reply = chain_grant::grant(host, &database, request, host.user_hash.clone())
        .await
        .map_err(|_| MailboxError::Contract("invite.grant"))?;
    invite::save_grant(
        &host.home,
        &invite.address,
        &reply.entry_hash,
        reply.until_ms,
    )?;
    Ok((reply.entry_hash, reply.until_ms))
}

struct PendingJoin<'a> {
    invite: &'a OpenInvite,
    key: &'a SigningKey,
    seed: &'a [u8; 32],
    accepted: &'a encrypted_mailbox::AcceptedInviteRequest,
    entry_hash: &'a str,
    until_ms: u64,
    now_ms: u64,
}

async fn upload_join(host: &Host, pending: &PendingJoin<'_>) -> Result<(), MailboxError> {
    let creds = crate::cloud::load_verified_cloud_credentials(&host.home)
        .map_err(|_| MailboxError::Configuration("credentials"))?
        .ok_or(MailboxError::Configuration("credentials"))?;
    let expected = crate::profile::endpoints::Environment::for_upgrade()
        .map_err(|_| MailboxError::Configuration("environment"))?;
    if creds.env != expected {
        return Err(MailboxError::Configuration("environment"));
    }
    let read_key = crate::host::owned::content_encryption_key(
        pending.seed,
        &pending.invite.token.body.database_id.to_hex(),
    )
    .map_err(|_| MailboxError::Configuration("read_key"))?;
    let material = JoinMaterial {
        joiner: pending.accepted.joiner,
        joiner_encryption: pending.accepted.encryption_key,
        read_key: &*read_key,
        entry_hash: pending.entry_hash,
        until_ms: pending.until_ms,
        now_ms: pending.now_ms,
    };
    let object = invite::seal_join(pending.key, &pending.invite.token, &material)?;
    let client = MailboxClient::connect(creds.env, creds.api_key.as_str())?;
    client.upload(&object).await?;
    invite::finish_owner(&host.home, &pending.invite.address)
}

async fn sleep_until(shutdown: &AtomicBool, interval: Duration) {
    let until = Instant::now() + interval;
    while !shutdown.load(Ordering::Acquire) && Instant::now() < until {
        let remaining = until.saturating_duration_since(Instant::now());
        tokio::time::sleep(Duration::from_millis(250).min(remaining)).await;
    }
}
