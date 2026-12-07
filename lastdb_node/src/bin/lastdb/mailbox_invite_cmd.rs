//! The one command printed by `lastdb mailbox invite create`, and joiner `redeem` execution.
//!
//! The last argument is the base64url token. On DEV the command starts with
//! `LASTDB_ENV=dev`. The script sets `LASTDB_MAILBOX=1` only for redeem.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use app_identity_crypto::SigningKey;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use encrypted_mailbox::{
    invite_request_address, invite_response_address, AcceptedInviteJoin, InviteToken,
    ObjectAddress, Signed,
};
use lastdb_node::jobs::mailbox_invite;
use lastdb_node::mailbox::invite::{self, JoinPreflight};
use lastdb_node::mailbox::MailboxError;
use lastdb_node::profile::endpoints::Environment;
use serde_json::json;
use zeroize::Zeroizing;

use crate::upgrade::SignedInstall;
use crate::PostOutcome;

const SCRIPT: &str = include_str!("mailbox_invite_bootstrap.sh");
const ARCHIVE_PREFIXES: [&str; 2] = [
    "https://github.com/EdgeVector/lastdb/releases/download/",
    "https://github.com/EdgeVector/homebrew-lastdb/releases/download/",
];
/// Wait up to 30 seconds (`120 * 250ms`) when a concurrently booting `lastdbd` holds the home lock.
const ATTACH_LOCK_RETRIES: u32 = 120;
const ATTACH_LOCK_RETRY_MS: u64 = 250;

/// Shell command a machine without LastDB can run. The token is the last argument.
pub(crate) fn install_command(
    home: &Path,
    env: Environment,
    token: &[u8],
) -> Result<String, String> {
    let releases = crate::upgrade::signed_stable_releases(home, env)?;
    let word = token_word(token)?;
    let script = render_script(env, &releases)
        .map_err(|err| format!("{err}; the invite was not registered"))?;
    Ok(wrap(env, &script, word.as_str()))
}

/// Validate environment, preflight registry state, spend the invite voucher, and attach the database.
pub(crate) fn redeem_invite(
    home: &Path,
    token_word: &str,
    name: Option<&str>,
) -> Result<(), String> {
    let env = mailbox_invite::joiner_environment(home)?;
    let token = invite::parse_token(token_word).map_err(|error| error.to_string())?;
    let now = crate::mailbox_cmds::now_ms()?;
    invite::sweep_expired(home, now);
    let seed = crate::mailbox_cmds::identity_seed(home)?;
    let key = SigningKey::from_bytes(&seed);
    let req_addr = request_address(&token);
    let preflight = invite::preflight_join_target(home, &seed, &token)?;
    if let JoinPreflight::RegisteredGiven { key_hex } = &preflight {
        let check_ms = now
            .min(token.body.ends_at_ms.get().saturating_sub(1))
            .max(1);
        if let Some(opened) = load_saved_join(home, &key, &token, check_ms)? {
            let opened_key = Zeroizing::new(app_identity_crypto::hex_lower(
                opened.body.read_key.as_bytes(),
            ));
            if opened_key.as_str() == key_hex.as_str() {
                let _ = invite::finish_request(home, &req_addr);
                print_joined(&token, &opened);
                return Ok(());
            }
            return Err(format!(
                "database {} is already registered with a different read key",
                token.body.database_id.to_hex()
            ));
        }
    }
    let saved_join = if now < token.body.ends_at_ms.get() {
        load_saved_join(home, &key, &token, now)?
    } else {
        None
    };
    if saved_join.is_none() && now >= token.body.ends_at_ms.get() {
        let _ = invite::finish_request(home, &req_addr);
        return Err(MailboxError::Expired.to_string());
    }
    // The release list fetch builds its own runtime. It must run before redeem's.
    // A failed check returns here, before the sealed request is stored or the voucher is spent.
    crate::upgrade::require_verified_release(home, env)?;
    if let Some(opened) = saved_join {
        attach_joined(home, &seed, env, &opened)?;
        let _ = invite::finish_request(home, &req_addr);
        print_joined(&token, &opened);
        return Ok(());
    }
    let joiner_name = name.map_or_else(|| Cow::Owned(invite::default_joiner_name()), Cow::Borrowed);
    let object = stored_request(home, &key, &token, &joiner_name)?;
    let opened = crate::block_on("mailbox invite", async {
        invite::spend_request(home, env, &token, &object, crate::mailbox_cmds::now_ms()?)
            .await
            .map_err(|error| error.to_string())?;
        let (resp_bytes, opened) = invite::poll_join_response(env, &key, &token, || {
            crate::mailbox_cmds::now_ms().map_err(|_| MailboxError::Configuration("clock"))
        })
        .await
        .map_err(|error| error.to_string())?;
        invite::save_response(home, &response_address(&token), &resp_bytes)
            .map_err(|error| error.to_string())?;
        Ok(opened)
    })?;
    attach_joined(home, &seed, env, &opened)?;
    let _ = invite::finish_request(home, &req_addr);
    print_joined(&token, &opened);
    Ok(())
}

fn load_saved_join(
    home: &Path,
    key: &SigningKey,
    token: &Signed<InviteToken>,
    now: u64,
) -> Result<Option<AcceptedInviteJoin>, String> {
    let Some(saved) =
        invite::load_response(home, &response_address(token)).map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    Ok(invite::open_join(&saved, key, token, now).ok())
}

fn attach_joined(
    home: &Path,
    seed: &[u8; 32],
    env: Environment,
    opened: &AcceptedInviteJoin,
) -> Result<(), String> {
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let link = mailbox_invite::encode_join_share_link(env, opened)?;
    let body = json!({ "link": link.as_str() });
    for attempt in 0..=ATTACH_LOCK_RETRIES {
        match crate::post_json_outcome(
            &socket,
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
                        if err.starts_with("another owner holds the home ")
                            && attempt < ATTACH_LOCK_RETRIES =>
                    {
                        std::thread::sleep(Duration::from_millis(ATTACH_LOCK_RETRY_MS));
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
    let now = crate::mailbox_cmds::now_ms()?;
    let object = invite::seal_request(key, token, name, now).map_err(|error| error.to_string())?;
    invite::save_request(home, &address, &object).map_err(|error| error.to_string())?;
    Ok(object)
}

fn request_address(token: &Signed<InviteToken>) -> ObjectAddress {
    invite_request_address(token.body.invite_secret.as_bytes())
}

fn response_address(token: &Signed<InviteToken>) -> ObjectAddress {
    invite_response_address(token.body.invite_secret.as_bytes())
}

fn token_word(token: &[u8]) -> Result<Zeroizing<String>, String> {
    let word = Zeroizing::new(URL_SAFE_NO_PAD.encode(token));
    let safe = !word.is_empty()
        && word
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
    if safe {
        Ok(word)
    } else {
        Err("invite token cannot be passed as a command argument".into())
    }
}

fn render_script(env: Environment, releases: &[SignedInstall]) -> Result<String, String> {
    if !SCRIPT.contains("%%ENV%%") || !SCRIPT.contains("%%RELEASES%%") {
        return Err("invite install script is incomplete".into());
    }
    let mut arms = String::new();
    for release in releases {
        arms.push_str(&shell_arm(release)?);
    }
    let script = SCRIPT
        .replace("%%ENV%%", env_word(env))
        .replace("%%RELEASES%%\n", &arms);
    if script.contains("%%ENV%%") || script.contains("%%RELEASES%%") {
        return Err("invite install script was not filled in".into());
    }
    if !script.ends_with('\n') || script.lines().any(|line| line == "LASTDB_INVITE") {
        return Err("invite install script collides with its delimiter".into());
    }
    Ok(script)
}

fn env_word(env: Environment) -> &'static str {
    match env {
        Environment::Dev => "dev",
        Environment::Prod => "prod",
    }
}

fn wrap(env: Environment, script: &str, token: &str) -> String {
    let body =
        format!("sh -c \"$(cat <<'LASTDB_INVITE'\n{script}LASTDB_INVITE\n)\" invite '{token}'");
    match env {
        Environment::Dev => format!("LASTDB_ENV=dev {body}"),
        Environment::Prod => body,
    }
}

fn shell_arm(release: &SignedInstall) -> Result<String, String> {
    check_release(release)?;
    let mut arm = String::new();
    write_arm(&mut arm, release).map_err(|_| "cannot render the install command".to_owned())?;
    Ok(arm)
}

fn write_arm(arm: &mut String, release: &SignedInstall) -> std::fmt::Result {
    let target = &release.target;
    let url = &release.archive_url;
    let sha = &release.archive_sha256;
    let bytes = release.archive_bytes;
    let lastdb_sha = &release.lastdb_sha256;
    let lastdb_size = release.lastdb_size;
    let lastdbd_sha = &release.lastdbd_sha256;
    let lastdbd_size = release.lastdbd_size;
    let signing = &release.signing;
    writeln!(arm, "    {target})")?;
    writeln!(arm, "        url='{url}'")?;
    writeln!(arm, "        sha='{sha}'")?;
    writeln!(arm, "        bytes={bytes}")?;
    writeln!(arm, "        lastdb_sha='{lastdb_sha}'")?;
    writeln!(arm, "        lastdb_size={lastdb_size}")?;
    writeln!(arm, "        lastdbd_sha='{lastdbd_sha}'")?;
    writeln!(arm, "        lastdbd_size={lastdbd_size}")?;
    writeln!(arm, "        signing='{signing}'")?;
    writeln!(arm, "        ;;")?;
    Ok(())
}

fn check_release(release: &SignedInstall) -> Result<(), String> {
    let target = release.target.as_str();
    if !exemem_cloud_api::node_release::NODE_TARGETS.contains(&target) {
        return Err(format!(
            "release target {target} is not on the signed channel"
        ));
    }
    if !url_ok(&release.archive_url, target)
        || !is_hex(&release.archive_sha256)
        || !is_hex(&release.lastdb_sha256)
        || !is_hex(&release.lastdbd_sha256)
        || release.archive_bytes == 0
        || release.lastdb_size == 0
        || release.lastdbd_size == 0
    {
        return Err(format!(
            "release for {target} cannot be embedded in the install command"
        ));
    }
    match release.signing.as_str() {
        "none" if target.ends_with("apple-darwin") => {
            Err(format!("release for {target} is not Developer ID signed"))
        }
        "developer-id" | "none" => Ok(()),
        _ => Err(format!(
            "release for {target} names an unknown signing mode"
        )),
    }
}

fn url_ok(url: &str, target: &str) -> bool {
    let suffix = format!("/lastdb-{target}.tar.gz");
    let plain = url.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/' | b':')
    });
    plain
        && !url.contains("..")
        && ARCHIVE_PREFIXES
            .iter()
            .any(|prefix| url.starts_with(prefix))
        && url.ends_with(&suffix)
}

fn is_hex(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}
