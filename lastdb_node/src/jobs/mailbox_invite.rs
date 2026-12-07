//! Owner invite poll. It runs when mailbox is on for the home.
//!
//! Every 60 seconds it reads an open request, signs one grant on the signed
//! log, and uploads the join. The grant ends at the token end. There is no
//! revocation. Consent-code invites do not reach this task. A home with no
//! cloud credentials leaves the poll idle and does not fail daemon start.

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use encrypted_mailbox::{AcceptedInviteJoin, ObjectKind};
use tokio::task::JoinHandle;
use tracing::Instrument;
use zeroize::Zeroizing;

use crate::cloud::{load_verified_cloud_credentials, VerifiedHomeCredentials};
use crate::host::Host;
use crate::log_sync::chain_grant::{self, GrantRequest};
use crate::mailbox::invite::{self, upload_owner_join, JoinMaterial, OpenInvite, OwnerJoinUpload};
use crate::mailbox::{MailboxClient, MailboxError};
use crate::profile::endpoints::Environment;

const MIN_PERIOD_MS: u64 = 1_000;

/// Context for answering one open invite on an owner home.
pub struct OwnerAnswerContext<'a> {
    /// Owner home directory.
    pub home: &'a Path,
    /// Authenticated paid mailbox client.
    pub client: &'a MailboxClient,
    /// Owner 32-byte identity seed.
    pub seed: &'a [u8; 32],
    /// Owner Ed25519 signing key.
    pub key: &'a SigningKey,
    /// Current wall-clock time in milliseconds since the epoch.
    pub now_ms: u64,
}

/// The owner poll when mailbox is on for this home. Otherwise no task.
///
/// Missing mailbox directories are created here, including on a home that
/// predates mailbox. Creation does not read cloud credentials. A failure to
/// create them leaves polling off and does not stop the daemon.
pub fn background(
    host: Arc<Host>,
    shutdown: Arc<AtomicBool>,
) -> Option<(&'static str, JoinHandle<()>)> {
    if !crate::mailbox::enabled_for_home(&host.home) {
        return None;
    }
    if let Err(error) = crate::mailbox::invite::prepare_home_dirs(&host.home) {
        tracing::warn!(
            target: "lastdbd::mailbox",
            %error,
            "mailbox directories were not created; invite polling stays off"
        );
        return None;
    }
    Some(("mailbox invite", spawn(host, shutdown)))
}

/// Strictly parse any explicit `LASTDB_ENV` / `LASTDB_CLOUD_ENV` override, failing closed on typos.
pub fn verify_explicit_env() -> Result<Option<Environment>, String> {
    for var in ["LASTDB_ENV", "LASTDB_CLOUD_ENV"] {
        let Ok(raw) = std::env::var(var) else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let env = Environment::try_from_str(trimmed).map_err(|_| {
            format!("{var} has unrecognized value '{trimmed}'; expected 'prod' or 'dev'")
        })?;
        return Ok(Some(env));
    }
    Ok(None)
}

/// Load verified cloud credentials for `home` with user-facing CLI error diagnostics.
pub fn owner_credentials_checked(home: &Path) -> Result<VerifiedHomeCredentials, String> {
    let explicit = verify_explicit_env()?;
    let creds = load_verified_cloud_credentials(home)?
        .ok_or_else(|| "a paid cloud account is required to register an invite".to_owned())?;
    if let Some(expected) = explicit.or_else(Environment::explicit_from_env) {
        if creds.env != expected {
            return Err(
                "saved cloud environment does not match LASTDB_ENV/LASTDB_CLOUD_ENV".into(),
            );
        }
    }
    Ok(creds)
}

/// Resolve the target environment for `redeem` from `LASTDB_ENV`/`LASTDB_CLOUD_ENV` or saved credentials.
pub fn joiner_environment(home: &Path) -> Result<Environment, String> {
    let explicit = verify_explicit_env()?.or_else(Environment::explicit_from_env);
    if let Some(saved_env) = crate::cloud::saved_cloud_environment(home)? {
        if let Some(expected) = explicit {
            if saved_env != expected {
                return Err(
                    "saved cloud environment does not match LASTDB_ENV; pass --data-dir for a separate home"
                        .into(),
                );
            }
        }
    }
    if let Some(creds) = load_verified_cloud_credentials(home)? {
        if let Some(expected) = explicit {
            if creds.env != expected {
                return Err(
                    "saved cloud environment does not match LASTDB_ENV; pass --data-dir for a separate home"
                        .into(),
                );
            }
        }
        return Ok(creds.env);
    }
    Ok(explicit.unwrap_or(Environment::Prod))
}

/// Load verified cloud credentials for `home` and cross-check any explicit environment override.
pub fn load_owner_credentials(home: &Path) -> Result<VerifiedHomeCredentials, MailboxError> {
    owner_credentials(home)?.ok_or(MailboxError::Configuration("credentials"))
}

/// Verified credentials, or `None` when this home has no cloud account.
///
/// A missing account is not a configuration failure. A saved account that does
/// not verify still is.
fn owner_credentials(home: &Path) -> Result<Option<VerifiedHomeCredentials>, MailboxError> {
    let explicit = verify_explicit_env().map_err(|_| MailboxError::Configuration("environment"))?;
    let Some(creds) = load_verified_cloud_credentials(home)
        .map_err(|_| MailboxError::Configuration("credentials"))?
    else {
        return Ok(None);
    };
    if let Some(expected) = explicit.or_else(Environment::explicit_from_env) {
        if creds.env != expected {
            return Err(MailboxError::Configuration("environment"));
        }
    }
    Ok(Some(creds))
}

/// Verify that `database_id` exists and is owned (`ReadKey::Derived`) in `home`.
pub fn require_owned_database(
    home: &Path,
    node_seed: &[u8; 32],
    database_id: &str,
) -> Result<(), String> {
    crate::host::owned::require_owned_database(home, node_seed, database_id)
}

/// Encode canonical open-link registration material for an accepted mailbox join.
pub fn encode_join_share_link(
    env: Environment,
    joined: &AcceptedInviteJoin,
) -> Result<Zeroizing<String>, String> {
    crate::share_link::encode_mailbox_join(
        env,
        joined.owner,
        joined.body.database_id,
        joined.body.read_key.as_bytes(),
    )
    .map_err(str::to_owned)
}

/// Register a joined database directly into `<home>/databases/registry.json` when `lastdbd` is offline.
pub fn register_joined_offline(
    home: &Path,
    node_seed: &[u8; 32],
    raw_link: &str,
) -> Result<(), String> {
    crate::host::owned::register_received_offline(home, node_seed, raw_link)
}

/// Answer one open invite if a valid request has arrived, delegating grant signing when needed.
pub async fn answer_open_invite<F, Fut>(
    ctx: &OwnerAnswerContext<'_>,
    item: &OpenInvite,
    sign_fn: F,
) -> Result<(), MailboxError>
where
    F: FnOnce(encrypted_mailbox::NodeKey) -> Fut,
    Fut: Future<Output = Result<Option<(String, u64)>, MailboxError>>,
{
    if ctx.now_ms == 0 || ctx.now_ms >= item.token.body.ends_at_ms.get() {
        return invite::finish_owner(ctx.home, &item.address);
    }
    let Some(object) = ctx.client.fetch(ObjectKind::Mailbox, &item.address).await? else {
        return Ok(());
    };
    let accepted = match invite::open_request(&object, ctx.key, &item.token, ctx.now_ms) {
        Ok(accepted) => accepted,
        Err(error) if error.is_transient() || matches!(error, MailboxError::Status(_)) => {
            return Err(error);
        }
        Err(_) => return invite::finish_owner(ctx.home, &item.address),
    };
    tracing::info!(
        target: "lastdbd::mailbox",
        address = %item.address,
        joiner = %accepted.display_name,
        fingerprint = %accepted.fingerprint,
        "invite request accepted"
    );
    let (entry_hash, until_ms) = if let Some(grant) = &item.grant {
        grant.clone()
    } else {
        let Some(signed) = sign_fn(accepted.joiner).await? else {
            return Ok(());
        };
        invite::save_grant(ctx.home, &item.address, &signed.0, signed.1)?;
        signed
    };
    let read_key =
        crate::host::owned::content_encryption_key(ctx.seed, &item.token.body.database_id.to_hex())
            .map_err(|_| MailboxError::Configuration("read_key"))?;
    let material = JoinMaterial {
        joiner: accepted.joiner,
        joiner_encryption: accepted.encryption_key,
        read_key: &read_key,
        entry_hash: &entry_hash,
        until_ms,
        now_ms: ctx.now_ms,
    };
    upload_owner_join(&OwnerJoinUpload {
        home: ctx.home,
        client: ctx.client,
        invite: item,
        key: ctx.key,
        material: &material,
    })
    .await
}

fn spawn(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            while !shutdown.load(Ordering::Acquire) {
                if !crate::prepare_stop::holding() {
                    pass(&host).await;
                }
                sleep_until(&shutdown, Duration::from_secs(invite::OWNER_POLL_SECS)).await;
            }
        }
        .in_current_span(),
    )
}

async fn pass(host: &Host) {
    if !crate::mailbox::enabled_for_home(&host.home) {
        return;
    }
    invite::sweep_expired(&host.home, chain_grant::now_ms());
    let open = match invite::list_open(&host.home) {
        Ok(open) => open,
        Err(error) => {
            tracing::warn!(target: "lastdbd::mailbox", %error, "invite list failed");
            return;
        }
    };
    for invite in open {
        if crate::prepare_stop::holding() {
            break;
        }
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
    let Some(creds) = owner_credentials(&host.home)? else {
        return Ok(());
    };
    let Some(seed) = crate::offline_home::read_home_identity_seed(&host.home)
        .map_err(|_| MailboxError::Configuration("identity"))?
    else {
        return Err(MailboxError::Configuration("identity"));
    };
    let key = SigningKey::from_bytes(&seed);
    let client = MailboxClient::connect(creds.env, creds.api_key.as_str())?;
    let ctx = OwnerAnswerContext {
        home: &host.home,
        client: &client,
        seed: &seed,
        key: &key,
        now_ms: now,
    };
    answer_open_invite(&ctx, invite, |joiner| async move {
        let Some(_guard) = crate::prepare_stop::admit() else {
            return Ok(None);
        };
        sign_grant(host, invite, joiner, now).await.map(Some)
    })
    .await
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
        .map_err(|err| {
            let info = err.reply();
            tracing::warn!(
                target: "lastdbd::mailbox",
                address = %invite.address,
                database = %database,
                status = info.status,
                cause = info.message,
                "failed to author signed grant for mailbox invite"
            );
            if info.retry {
                MailboxError::Transport
            } else {
                MailboxError::Contract("invite.grant")
            }
        })?;
    Ok((reply.entry_hash, reply.until_ms))
}

async fn sleep_until(shutdown: &AtomicBool, interval: Duration) {
    let until = Instant::now() + interval;
    while !shutdown.load(Ordering::Acquire) && Instant::now() < until {
        let remaining = until.saturating_duration_since(Instant::now());
        tokio::time::sleep(Duration::from_millis(250).min(remaining)).await;
    }
}
