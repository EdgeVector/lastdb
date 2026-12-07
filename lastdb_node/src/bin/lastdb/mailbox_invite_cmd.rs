//! The one command printed by `lastdb mailbox invite create`.
//!
//! The last argument is the base64url token. On DEV the command starts with
//! `LASTDB_ENV=dev`. The script sets `LASTDB_MAILBOX=1` only for redeem.

use std::fmt::Write as _;
use std::path::Path;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use lastdb_node::profile::endpoints::Environment;
use zeroize::Zeroizing;

use crate::upgrade::SignedInstall;

const SCRIPT: &str = include_str!("mailbox_invite_bootstrap.sh");
const ARCHIVE_PREFIXES: [&str; 2] = [
    "https://github.com/EdgeVector/lastdb/releases/download/",
    "https://github.com/EdgeVector/homebrew-lastdb/releases/download/",
];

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
    if !lastdb_cloud_api::node_release::NODE_TARGETS.contains(&target) {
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
