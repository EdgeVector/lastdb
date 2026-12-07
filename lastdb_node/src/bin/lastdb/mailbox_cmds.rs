//! `lastdb mailbox invite`. Off unless `LASTDB_MAILBOX=1`.
//!
//! The consent-code share commands are a different path and are not called here.

use std::path::{Path, PathBuf};
use std::time::Duration;

use app_identity_crypto::SigningKey;
use clap::Subcommand;
use encrypted_mailbox::{InviteToken, ObjectKind, Role, Signed};
use lastdb_node::mailbox::invite::{self, IssueInvite, IssuedInvite};
use lastdb_node::mailbox::{self, fetch_public, MailboxError};
use lastdb_node::offline_home::Directory;
use lastdb_node::profile::endpoints::Environment;
use zeroize::Zeroizing;

#[derive(Subcommand, Debug)]
pub(crate) enum MailboxCommand {
    /// Create or redeem a mailbox invite.
    #[command(subcommand)]
    Invite(InviteCommand),
}

#[derive(Subcommand, Debug)]
pub(crate) enum InviteCommand {
    /// Print one redeem command. The token is its argument.
    Create {
        /// Database id, 64 lowercase hex characters.
        #[arg(long)]
        database: String,
        /// Grant role: read, submit, or write.
        #[arg(long)]
        role: String,
        /// Owner name shown with the key fingerprint.
        #[arg(long)]
        name: String,
    },
    /// Install check, then spend the one-time token.
    Redeem {
        /// Token argument from the owner's command.
        token: String,
        /// Joiner name shown to the owner.
        #[arg(long)]
        name: String,
    },
}

pub(crate) fn run(data_dir: Option<PathBuf>, command: MailboxCommand) -> Result<(), String> {
    if !mailbox::enabled() {
        return Err(MailboxError::Disabled.to_string());
    }
    let MailboxCommand::Invite(invite) = command;
    let home = lastdb_node::host::resolve_home(data_dir)?;
    // The offline home opener refuses a symlink component and reports that as a
    // disk failure. Connect and share contact resolve the path first.
    let home = std::fs::canonicalize(&home)
        .map_err(|_| "mailbox home must be an existing directory".to_owned())?;
    match invite {
        InviteCommand::Create {
            database,
            role,
            name,
        } => create(&home, &database, &role, &name),
        InviteCommand::Redeem { token, name } => redeem(&home, &token, &name),
    }
}

fn create(home: &Path, database: &str, role: &str, name: &str) -> Result<(), String> {
    let role = Role::parse(role).ok_or_else(|| "role must be read, submit, or write".to_owned())?;
    let key = signing_key(home)?;
    let issued = invite::issue(
        &key,
        &IssueInvite {
            display_name: name.to_owned(),
            database_id: database.to_owned(),
            role,
            now_ms: now_ms()?,
        },
    )
    .map_err(|error| error.to_string())?;
    invite::save_owner(home, &issued).map_err(|error| error.to_string())?;
    register_voucher(home, &issued)?;
    println!("{}", issued.command);
    eprintln!(
        "invite ends at {}; request address {}",
        issued.ends_at_ms, issued.request
    );
    Ok(())
}

fn register_voucher(home: &Path, issued: &IssuedInvite) -> Result<(), String> {
    let creds = lastdb_node::cloud::load_verified_cloud_credentials(home)?
        .ok_or_else(|| "a paid cloud account is required to register an invite".to_owned())?;
    let env = Environment::for_upgrade()?;
    if creds.env != env {
        let _ = invite::finish_owner(home, &issued.request);
        return Err("saved cloud environment does not match this build".into());
    }
    let request = exemem_cloud_api::mailbox::MailboxVoucherRequest {
        voucher_hash: issued.voucher_hash_hex.clone(),
        address: issued.request.hex(),
        ends_at_ms: issued.ends_at_ms,
    };
    let now = now_ms()?;
    let registered = crate::block_on("mailbox voucher", async {
        let client = mailbox::MailboxClient::connect(env, creds.api_key.as_str())
            .map_err(|error| error.to_string())?;
        client
            .register_voucher(&request, now)
            .await
            .map_err(|error| error.to_string())
    });
    if let Err(error) = registered {
        let _ = invite::finish_owner(home, &issued.request);
        return Err(error);
    }
    Ok(())
}

fn redeem(home: &Path, token_word: &str, name: &str) -> Result<(), String> {
    let token = invite::parse_token(token_word).map_err(|error| error.to_string())?;
    let key = signing_key(home)?;
    // The release list fetch builds its own runtime. It must run before redeem's.
    crate::upgrade::require_verified_release(home)?;
    let object = stored_request(home, &key, &token, name)?;
    crate::block_on("mailbox invite", finish_redeem(home, &key, &token, &object))
}

fn stored_request(
    home: &Path,
    key: &SigningKey,
    token: &Signed<InviteToken>,
    name: &str,
) -> Result<Vec<u8>, String> {
    let address = request_address(token);
    if let Some(existing) =
        invite::load_request(home, &address).map_err(|error| error.to_string())?
    {
        return Ok(existing);
    }
    let object =
        invite::seal_request(key, token, name, now_ms()?).map_err(|error| error.to_string())?;
    invite::save_request(home, &address, &object).map_err(|error| error.to_string())?;
    Ok(object)
}

async fn finish_redeem(
    home: &Path,
    key: &SigningKey,
    token: &Signed<InviteToken>,
    object: &[u8],
) -> Result<(), String> {
    spend(home, token, object).await?;
    let joined = poll_response(key, token).await?;
    invite::save_response(home, &response_address(token), &joined.object)
        .map_err(|error| error.to_string())?;
    println!(
        "joined {} as {} until {}; owner {}",
        token.body.database_id.to_hex(),
        token.body.role.wire(),
        joined.until_ms,
        joined.owner
    );
    Ok(())
}

async fn spend(home: &Path, token: &Signed<InviteToken>, object: &[u8]) -> Result<(), String> {
    let env = Environment::for_upgrade()?;
    let address = request_address(token);
    match mailbox::invite_upload(env, &token.body.voucher.to_hex(), object).await {
        Ok(_) => Ok(()),
        Err(MailboxError::WriteOnce | MailboxError::Status(403)) => {
            let stored = invite::load_request(home, &address)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "the sealed request was not stored".to_owned())?;
            let remote = fetch_public(env, ObjectKind::Mailbox, &address)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| MailboxError::WriteOnce.to_string())?;
            invite::retry_decision(&stored, &remote).map_err(|error| error.to_string())?;
            Ok(())
        }
        Err(error) => Err(error.to_string()),
    }
}

struct Joined {
    object: Vec<u8>,
    until_ms: u64,
    owner: encrypted_mailbox::NodeKey,
}

async fn poll_response(key: &SigningKey, token: &Signed<InviteToken>) -> Result<Joined, String> {
    let mut step = 0u32;
    loop {
        if now_ms()? >= token.body.ends_at_ms.get() {
            return Err(MailboxError::Expired.to_string());
        }
        tokio::time::sleep(Duration::from_secs(invite::joiner_wait_secs(step))).await;
        step = step.saturating_add(1);
        let now = now_ms()?;
        if now >= token.body.ends_at_ms.get() {
            return Err(MailboxError::Expired.to_string());
        }
        if let Some(object) = fetch_response(token).await? {
            let opened =
                invite::open_join(&object, key, token, now).map_err(|error| error.to_string())?;
            return Ok(Joined {
                object,
                until_ms: opened.body.grant_until_ms.get(),
                owner: opened.owner,
            });
        }
    }
}

async fn fetch_response(token: &Signed<InviteToken>) -> Result<Option<Vec<u8>>, String> {
    let env = Environment::for_upgrade()?;
    fetch_public(env, ObjectKind::Mailbox, &response_address(token))
        .await
        .map_err(|error| error.to_string())
}

fn request_address(token: &Signed<InviteToken>) -> encrypted_mailbox::ObjectAddress {
    encrypted_mailbox::invite_request_address(token.body.invite_secret.as_bytes())
}

fn response_address(token: &Signed<InviteToken>) -> encrypted_mailbox::ObjectAddress {
    encrypted_mailbox::invite_response_address(token.body.invite_secret.as_bytes())
}

fn signing_key(home: &Path) -> Result<SigningKey, String> {
    let seed = identity_seed(home)?;
    Ok(SigningKey::from_bytes(&seed))
}

fn identity_seed(home: &Path) -> Result<Zeroizing<[u8; 32]>, String> {
    let opened = Directory::open(home).map_err(|error| error.to_string())?;
    opened.identity_seed()?.ok_or_else(|| {
        format!(
            "no identity.key found in {}; run 'lastdb setup' first",
            home.display()
        )
    })
}

fn now_ms() -> Result<u64, String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "the system clock is before the epoch".to_owned())?;
    u64::try_from(now.as_millis()).map_err(|_| "the system clock is out of range".to_owned())
}
