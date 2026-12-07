//! `lastdb mailbox invite`. On unless mailbox is turned off.
//!
//! The consent-code share commands are a different path and are not called here.

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use app_identity_crypto::SigningKey;
use clap::Subcommand;
use encrypted_mailbox::Role;
use lastdb_node::cloud::VerifiedHomeCredentials;
use lastdb_node::jobs::mailbox_invite::{self, OwnerAnswerContext};
use lastdb_node::mailbox::invite::{self, IssueInvite, IssuedInvite, OpenInvite};
use lastdb_node::mailbox::{self, MailboxClient, MailboxError};
use lastdb_node::offline_home::Directory;
use serde_json::json;
use zeroize::Zeroizing;

const MIN_GRANT_PERIOD_MS: u64 = 1_000;

enum GrantSocketError {
    Expired,
    Failed(String),
}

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
            crate::mailbox_invite_cmd::redeem_invite(&home, &token, name.as_deref())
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
    let request = exemem_cloud_api::mailbox::MailboxVoucherRequest {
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

fn poll_owner(home: &Path, socket: &Path, once: bool) -> Result<(), String> {
    crate::require_reachable(socket)?;
    let creds = mailbox_invite::owner_credentials_checked(home)?;
    let seed = identity_seed(home)?;
    let key = SigningKey::from_bytes(&seed);
    crate::block_on("mailbox poll", async {
        let client = MailboxClient::connect(creds.env, creds.api_key.as_str())
            .map_err(|error| error.to_string())?;
        loop {
            invite::sweep_expired(home, now_ms()?);
            let open = invite::list_open(home).map_err(|err| err.to_string())?;
            let mut last_err = None;
            for item in &open {
                if let Err(detail) =
                    poll_one_owner_item(home, socket, &client, &seed, &key, item).await
                {
                    eprintln!(
                        "warning: invite {} poll did not finish: {detail}",
                        item.address
                    );
                    last_err = Some(detail);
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

async fn poll_one_owner_item(
    home: &Path,
    socket: &Path,
    client: &MailboxClient,
    seed: &[u8; 32],
    key: &SigningKey,
    item: &OpenInvite,
) -> Result<(), String> {
    let now = now_ms()?;
    let ctx = OwnerAnswerContext {
        home,
        client,
        seed,
        key,
        now_ms: now,
    };
    let mut grant_cause = None;
    let result = mailbox_invite::answer_open_invite(&ctx, item, |joiner| {
        let mapped = match sign_grant_via_socket(socket, item, joiner, now) {
            Ok(signed) => Ok(Some(signed)),
            Err(GrantSocketError::Expired) => Err(MailboxError::Expired),
            Err(GrantSocketError::Failed(cause)) => {
                tracing::warn!(
                    target: "lastdb_node::mailbox",
                    address = %item.address,
                    cause = %cause,
                    "mailbox invite grant via daemon socket failed"
                );
                grant_cause = Some(cause);
                Err(MailboxError::Contract("invite.grant"))
            }
        };
        std::future::ready(mapped)
    })
    .await;
    result.map_err(|err| grant_cause.unwrap_or_else(|| err.to_string()))
}

fn sign_grant_via_socket(
    socket: &Path,
    item: &OpenInvite,
    joiner: encrypted_mailbox::NodeKey,
    now: u64,
) -> Result<(String, u64), GrantSocketError> {
    let ends = item.token.body.ends_at_ms.get();
    if ends.saturating_sub(now) < MIN_GRANT_PERIOD_MS {
        return Err(GrantSocketError::Expired);
    }
    let body = json!({
        "action": "grant",
        "database": item.token.body.database_id.to_hex(),
        "grantee": joiner.to_hex(),
        "role": item.token.body.role.wire(),
        "until_ms": ends,
    });
    let raw = crate::post_json_admin(socket, "/v1/x/databases", &body)
        .map_err(|err| GrantSocketError::Failed(format!("invite grant failed: {err}")))?;
    let value = crate::parse_json_or_error(&raw, "invite grant")
        .map_err(|err| GrantSocketError::Failed(format!("invite grant failed: {err}")))?;
    let reply: lastdb_api::DatabasesGrantReply = serde_json::from_value(value)
        .map_err(|err| GrantSocketError::Failed(format!("invalid invite grant reply: {err}")))?;
    Ok((reply.entry_hash, reply.until_ms))
}

pub(crate) fn identity_seed(home: &Path) -> Result<Zeroizing<[u8; 32]>, String> {
    let opened = Directory::open(home).map_err(|error| error.to_string())?;
    opened.identity_seed()?.ok_or_else(|| {
        format!(
            "no identity.key found in {}; run 'lastdb setup' first",
            home.display()
        )
    })
}

pub(crate) fn now_ms() -> Result<u64, String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "the system clock is before the epoch".to_owned())?;
    u64::try_from(now.as_millis()).map_err(|_| "the system clock is out of range".to_owned())
}
