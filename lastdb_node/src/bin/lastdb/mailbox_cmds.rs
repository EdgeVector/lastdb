//! `lastdb mailbox invite`. On unless mailbox is turned off.
//!
//! The consent-code share commands are a different path and are not called here.

use std::borrow::Cow;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use app_identity_crypto::SigningKey;
use clap::Subcommand;
use encrypted_mailbox::{AcceptedInviteJoin, InviteToken, Role, Signed};
use lastdb_node::cloud::VerifiedHomeCredentials;
use lastdb_node::jobs::mailbox_invite::{self, OwnerAnswerContext};
use lastdb_node::mailbox::invite::{self, IssueInvite, IssuedInvite, OpenInvite};
use lastdb_node::mailbox::{self, MailboxClient, MailboxError};
use lastdb_node::offline_home::Directory;
use lastdb_node::profile::endpoints::Environment;
use serde_json::json;
use zeroize::Zeroizing;

use crate::PostOutcome;

const MIN_GRANT_PERIOD_MS: u64 = 1_000;

#[derive(Subcommand, Debug)]
pub(crate) enum MailboxCommand {
    /// Create, redeem, or poll a mailbox invite.
    #[command(subcommand)]
    Invite(InviteCommand),
}

#[derive(Subcommand)]
pub(crate) enum InviteCommand {
    /// Print one command that installs the signed release, verifies it, and redeems.
    /// The token is the last argument.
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
    /// Install check, spend the one-time token, and attach the joined database.
    Redeem {
        /// Token argument from the owner's command.
        token: String,
        /// Joiner name shown to the owner (defaults to the local user or host name).
        #[arg(long)]
        name: Option<String>,
    },
    /// Poll open owner invites using the running daemon socket.
    Poll {
        /// Check open invites once and exit instead of polling every 60 seconds.
        #[arg(long)]
        once: bool,
    },
}

impl fmt::Debug for InviteCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create {
                database,
                role,
                name,
            } => formatter
                .debug_struct("Create")
                .field("database", database)
                .field("role", role)
                .field("name", name)
                .finish(),
            Self::Redeem { name, .. } => formatter
                .debug_struct("Redeem")
                .field("token", &"[REDACTED]")
                .field("name", name)
                .finish(),
            Self::Poll { once } => formatter.debug_struct("Poll").field("once", once).finish(),
        }
    }
}

pub(crate) fn run(data_dir: Option<PathBuf>, command: MailboxCommand) -> Result<(), String> {
    if !mailbox::enabled() {
        return Err(MailboxError::Disabled.to_string());
    }
    let MailboxCommand::Invite(invite) = command;
    let has_data_dir = data_dir.is_some();
    let (resolved_home, socket) = crate::resolve_client_home_and_socket(data_dir)?;
    // The offline home opener refuses a symlink component and reports that as a
    // disk failure. Connect and share contact resolve the path first.
    let home = std::fs::canonicalize(&resolved_home)
        .map_err(|_| "mailbox home must be an existing directory".to_owned())?;
    mailbox::prepare_home(&home).map_err(|error| error.to_string())?;
    let socket = if has_data_dir {
        lastdb_node::lastdb_uds::socket_path(&home)
    } else {
        socket
    };
    match invite {
        InviteCommand::Create {
            database,
            role,
            name,
        } => create(&home, &socket, &database, &role, &name),
        InviteCommand::Redeem { token, name } => {
            let token = Zeroizing::new(token);
            redeem(&home, &socket, &token, name.as_deref())
        }
        InviteCommand::Poll { once } => poll_owner(&home, &socket, once),
    }
}

fn create(
    home: &Path,
    socket: &Path,
    database: &str,
    role: &str,
    name: &str,
) -> Result<(), String> {
    let role = Role::parse(role).ok_or_else(|| "role must be read, submit, or write".to_owned())?;
    let seed = identity_seed(home)?;
    mailbox_invite::require_owned_database(home, &seed, database)?;
    let creds = mailbox_invite::owner_credentials_checked(home)?;
    let issued_at_ms = now_ms()?;
    let key = SigningKey::from_bytes(&seed);
    let mut issued = invite::issue(
        &key,
        &IssueInvite {
            env: creds.env,
            display_name: name.to_owned(),
            database_id: database.to_owned(),
            role,
            now_ms: issued_at_ms,
        },
    )
    .map_err(|error| error.to_string())?;
    // Replace the direct redeem line with the signed-channel install command.
    // Fetch the list before the voucher is registered.
    issued.command = crate::mailbox_invite_cmd::install_command(home, creds.env, &issued.token)?;
    register_voucher(&creds, &issued, issued_at_ms)?;
    invite::save_owner(home, &issued).map_err(|error| error.to_string())?;
    println!("{}", issued.command);
    eprintln!(
        "invite ends at {}; request address {}",
        issued.ends_at_ms, issued.request
    );
    warn_daemon_poll(socket);
    Ok(())
}

fn register_voucher(
    creds: &VerifiedHomeCredentials,
    issued: &IssuedInvite,
    now: u64,
) -> Result<(), String> {
    let request = lastdb_cloud_api::mailbox::MailboxVoucherRequest {
        voucher_hash: issued.voucher_hash_hex.clone(),
        address: issued.request.hex(),
        ends_at_ms: issued.ends_at_ms,
    };
    crate::block_on("mailbox voucher", async {
        let client = MailboxClient::connect(creds.env, creds.api_key.as_str())
            .map_err(|error| error.to_string())?;
        client
            .register_voucher(&request, now)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    })
}

fn warn_daemon_poll(socket: &Path) {
    if crate::probe_health(socket).is_err() {
        eprintln!(
            "warning: lastdbd is not reachable at {}; start it, or run 'lastdb mailbox invite poll', so this invite can be answered",
            socket.display()
        );
    } else {
        eprintln!(
            "note: lastdbd answers open invites while it is running (otherwise run 'lastdb mailbox invite poll')"
        );
    }
}

fn redeem(home: &Path, socket: &Path, token_word: &str, name: Option<&str>) -> Result<(), String> {
    let env = mailbox_invite::joiner_environment(home)?;
    let token = invite::parse_token(token_word).map_err(|error| error.to_string())?;
    let seed = identity_seed(home)?;
    let key = SigningKey::from_bytes(&seed);
    let joiner_name = name.map_or_else(|| Cow::Owned(invite::default_joiner_name()), Cow::Borrowed);
    // The release list fetch builds its own runtime. It must run before redeem's.
    // A failed check returns here, before the sealed request is stored or the voucher is spent.
    crate::upgrade::require_verified_release(home, env)?;
    if let Some(opened) = load_saved_join(home, &key, &token)? {
        attach_joined(home, socket, &seed, env, &opened)?;
        print_joined(&token, &opened);
        return Ok(());
    }
    let object = stored_request(home, &key, &token, &joiner_name)?;
    let opened = crate::block_on("mailbox invite", async {
        invite::spend_request(home, env, &token, &object, now_ms()?)
            .await
            .map_err(|error| error.to_string())?;
        let (resp_bytes, opened) = invite::poll_join_response(env, &key, &token, || {
            now_ms().map_err(|_| MailboxError::Configuration("clock"))
        })
        .await
        .map_err(|error| error.to_string())?;
        invite::save_response(home, &response_address(&token), &resp_bytes)
            .map_err(|error| error.to_string())?;
        Ok(opened)
    })?;
    attach_joined(home, socket, &seed, env, &opened)?;
    print_joined(&token, &opened);
    Ok(())
}

fn load_saved_join(
    home: &Path,
    key: &SigningKey,
    token: &Signed<InviteToken>,
) -> Result<Option<AcceptedInviteJoin>, String> {
    let Some(saved) =
        invite::load_response(home, &response_address(token)).map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    let now = now_ms()?;
    Ok(invite::open_join(&saved, key, token, now).ok())
}

fn attach_joined(
    home: &Path,
    socket: &Path,
    seed: &[u8; 32],
    env: Environment,
    opened: &AcceptedInviteJoin,
) -> Result<(), String> {
    let link = mailbox_invite::encode_join_share_link(env, opened)?;
    let body = json!({ "link": link.as_str() });
    for attempt in 1..=12u32 {
        match crate::post_json_outcome(
            socket,
            "/api/databases/accept",
            &body,
            lastdb_node::lastdb_uds::admin_handler_timeout(),
            "database registration",
        ) {
            PostOutcome::Ok(_) => return Ok(()),
            PostOutcome::Unavailable(_) => {
                match mailbox_invite::register_joined_offline(home, seed, &link) {
                    Ok(()) => return Ok(()),
                    Err(err)
                        if err.starts_with("another owner holds the home ") && attempt < 12 =>
                    {
                        std::thread::sleep(Duration::from_millis(250));
                    }
                    Err(err) => return Err(err),
                }
            }
            PostOutcome::Status { message, .. } | PostOutcome::Failed(message) => {
                return Err(message);
            }
        }
    }
    unreachable!()
}

fn print_joined(token: &Signed<InviteToken>, opened: &AcceptedInviteJoin) {
    println!(
        "joined {} as {} until {}; owner {}",
        token.body.database_id.to_hex(),
        token.body.role.wire(),
        opened.body.grant_until_ms.get(),
        opened.owner
    );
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

fn poll_owner(home: &Path, socket: &Path, once: bool) -> Result<(), String> {
    crate::require_reachable(socket)?;
    let creds = mailbox_invite::owner_credentials_checked(home)?;
    let seed = identity_seed(home)?;
    let key = SigningKey::from_bytes(&seed);
    crate::block_on("mailbox poll", async {
        let client = MailboxClient::connect(creds.env, creds.api_key.as_str())
            .map_err(|error| error.to_string())?;
        loop {
            let open = invite::list_open(home).map_err(|err| err.to_string())?;
            let mut last_err = None;
            for item in &open {
                let now = now_ms()?;
                let ctx = OwnerAnswerContext {
                    home,
                    client: &client,
                    seed: &seed,
                    key: &key,
                    now_ms: now,
                };
                if let Err(err) =
                    mailbox_invite::answer_open_invite(&ctx, item, |joiner| async move {
                        sign_grant_via_socket(socket, item, joiner, now).map(Some)
                    })
                    .await
                {
                    eprintln!(
                        "warning: invite {} poll did not finish: {err}",
                        item.address
                    );
                    last_err = Some(err.to_string());
                }
            }
            if once {
                return last_err.map_or(Ok(()), Err);
            }
            if invite::list_open(home)
                .map_err(|err| err.to_string())?
                .is_empty()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(invite::OWNER_POLL_SECS)).await;
        }
    })
}

fn sign_grant_via_socket(
    socket: &Path,
    item: &OpenInvite,
    joiner: encrypted_mailbox::NodeKey,
    now: u64,
) -> Result<(String, u64), MailboxError> {
    let ends = item.token.body.ends_at_ms.get();
    if ends.saturating_sub(now) < MIN_GRANT_PERIOD_MS {
        return Err(MailboxError::Expired);
    }
    let body = json!({
        "action": "grant",
        "database": item.token.body.database_id.to_hex(),
        "grantee": joiner.to_hex(),
        "role": item.token.body.role.wire(),
        "until_ms": ends,
    });
    let raw = crate::post_json_admin(socket, "/v1/x/databases", &body)
        .map_err(|_| MailboxError::Contract("invite.grant"))?;
    let value = crate::parse_json_or_error(&raw, "invite grant")
        .map_err(|_| MailboxError::Contract("invite.grant"))?;
    let reply: lastdb_api::DatabasesGrantReply =
        serde_json::from_value(value).map_err(|_| MailboxError::Contract("invite.grant"))?;
    Ok((reply.entry_hash, reply.until_ms))
}

fn request_address(token: &Signed<InviteToken>) -> encrypted_mailbox::ObjectAddress {
    encrypted_mailbox::invite_request_address(token.body.invite_secret.as_bytes())
}

fn response_address(token: &Signed<InviteToken>) -> encrypted_mailbox::ObjectAddress {
    encrypted_mailbox::invite_response_address(token.body.invite_secret.as_bytes())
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
