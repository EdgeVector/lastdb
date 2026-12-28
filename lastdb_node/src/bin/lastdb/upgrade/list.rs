//! The signed node release list: contract sections 2 to 4. A reader refuses the whole
//! list when any rule fails. The signature is checked on the exact downloaded bytes
//! before they are parsed.

pub(super) use lastdb_cloud_api::node_release::{NodeList, Release};

const ARCHIVE_PREFIXES: [&str; 2] = [
    "https://github.com/EdgeVector/lastdb/releases/download/",
    "https://github.com/EdgeVector/homebrew-lastdb/releases/download/",
];
const TARGETS: [&str; 3] = lastdb_cloud_api::node_release::NODE_TARGETS;

/// The target of this machine, as the list paths name it.
pub(super) fn host_target() -> Result<&'static str, String> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("macos", "aarch64") => Ok("aarch64-apple-darwin"),
        ("linux", "x86_64") => Ok("x86_64-unknown-linux-gnu"),
        ("linux", "aarch64") => Ok("aarch64-unknown-linux-gnu"),
        (os, arch) => Err(format!("no LastDB release exists for {os} on {arch}")),
    }
}

fn is_hex(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.len() <= 9 && text.bytes().all(|b| b.is_ascii_digit())
}

fn stable_version(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    parts.len() == 3 && parts.iter().all(|p| digits(p))
}

/// `X.Y.Z-nightly.YYYYMMDD.g<9 hex>`: the last nine characters are the start of the
/// source commit, the rule `nightly_package.py` applies.
fn nightly_version(version: &str, oid: &str) -> bool {
    let Some((base, rest)) = version.split_once("-nightly.") else {
        return false;
    };
    let Some((date, commit)) = rest.split_once(".g") else {
        return false;
    };
    stable_version(base)
        && date.len() == 8
        && date.bytes().all(|b| b.is_ascii_digit())
        && is_hex(commit, 9)
        && oid.starts_with(commit)
}

/// The release channel that can list `version`: `"nightly"` for a `-nightly.`
/// version, `"stable"` otherwise.
pub(super) fn channel_for_version(version: &str) -> &'static str {
    if version.contains("-nightly.") {
        "nightly"
    } else {
        "stable"
    }
}

pub(super) fn parse_time(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
}

/// The contract's section 3 rules. Any failure refuses the whole list.
pub(super) fn validate_list(
    list: &NodeList,
    channel: &str,
    target: &str,
    env_name: &str,
) -> Result<(), String> {
    validate_list_inner(list, channel, target, env_name, true)
}

/// Structural validation without enforcing `expires_at > now`, used when
/// reading the local anti-rollback cache after its validity window elapsed.
pub(super) fn validate_cached_list(
    list: &NodeList,
    channel: &str,
    target: &str,
    env_name: &str,
) -> Result<(), String> {
    validate_list_inner(list, channel, target, env_name, false)
}

fn validate_list_inner(
    list: &NodeList,
    channel: &str,
    target: &str,
    env_name: &str,
    check_expiry: bool,
) -> Result<(), String> {
    if list.kind != lastdb_cloud_api::node_release::NODE_LIST_KIND {
        return Err(format!(
            "the list is not a {} list",
            lastdb_cloud_api::node_release::NODE_LIST_KIND
        ));
    }
    if !TARGETS.contains(&target) || list.channel != channel || list.target != target {
        return Err("the list is for another channel or target".into());
    }
    if list.environment != env_name {
        return Err(format!(
            "the list is bound to another environment, not {env_name}"
        ));
    }
    let Some(generated) = parse_time(&list.generated_at) else {
        return Err("the list has no valid seq or generated_at".into());
    };
    if list.seq == 0 {
        return Err("the list has no valid seq or generated_at".into());
    }
    let expires_at = &list.expires_at;
    let exp = parse_time(expires_at).ok_or("the list has an invalid expires_at")?;
    if exp <= generated {
        return Err("the list expires_at is not after generated_at".into());
    }
    if check_expiry && chrono::Utc::now() > exp {
        return Err(format!("the signed release list expired at {expires_at}"));
    }
    if list.releases.is_empty() || list.releases.len() > 20 {
        return Err("the list must hold 1 to 20 releases".into());
    }
    let mut newest: Option<chrono::DateTime<chrono::Utc>> = None;
    for (i, release) in list.releases.iter().enumerate() {
        validate_release(release, channel, target)?;
        if list.releases[..i]
            .iter()
            .any(|r| r.version == release.version)
        {
            return Err(format!("the list names version {} twice", release.version));
        }
        let at = parse_time(&release.published_at).ok_or("a release has no valid published_at")?;
        if newest.is_some_and(|previous| at > previous) {
            return Err("the releases are not ordered newest first".into());
        }
        newest = Some(at);
    }
    Ok(())
}

fn validate_release(release: &Release, channel: &str, target: &str) -> Result<(), String> {
    let v = &release.version;
    let oid_ok = is_hex(&release.source_git_oid, 40);
    let version_ok = if channel == "stable" {
        stable_version(v)
    } else {
        nightly_version(v, &release.source_git_oid)
    };
    if !oid_ok || !version_ok || !super::state::valid_version_dir(v) {
        return Err(format!(
            "release {v} has an invalid version or source commit"
        ));
    }
    if parse_time(&release.published_at).is_none() {
        return Err(format!("release {v} has no valid published_at"));
    }
    let suffix = format!("/lastdb-{target}.tar.gz");
    if !ARCHIVE_PREFIXES
        .iter()
        .any(|p| release.archive_url.starts_with(p))
        || !release.archive_url.ends_with(&suffix)
        || release.archive_url.contains(['?', '#', ' '])
    {
        return Err(format!(
            "release {v} names an archive outside the release hosts"
        ));
    }
    if !is_hex(&release.archive_sha256, 64) || release.archive_bytes == 0 {
        return Err(format!("release {v} has an invalid archive hash or size"));
    }
    let names: Vec<&str> = release.binaries.iter().map(|b| b.name.as_str()).collect();
    if names.len() != 2 || !names.contains(&"lastdb") || !names.contains(&"lastdbd") {
        return Err(format!("release {v} must name exactly lastdb and lastdbd"));
    }
    if release
        .binaries
        .iter()
        .any(|b| !is_hex(&b.sha256, 64) || b.size == 0)
    {
        return Err(format!("release {v} has an invalid binary hash or size"));
    }
    let signing = if target.ends_with("apple-darwin") {
        "developer-id"
    } else {
        "none"
    };
    if release.signing != signing {
        return Err(format!(
            "release {v} must be signed '{signing}' on {target}"
        ));
    }
    if release.rollout.percent > 100 || parse_time(&release.rollout.started_at).is_none() {
        return Err(format!("release {v} has an invalid rollout"));
    }
    match release.status.as_str() {
        "active" if release.withdrawn_reason.is_none() && release.withdrawn_at.is_none() => Ok(()),
        "withdrawn" => {
            let reason = release.withdrawn_reason.as_deref().unwrap_or("");
            let at_ok = release
                .withdrawn_at
                .as_deref()
                .and_then(parse_time)
                .is_some();
            if reason.is_empty() || reason.chars().count() > 200 || reason.contains('\n') || !at_ok
            {
                Err(format!(
                    "release {v} is withdrawn without a valid reason or time"
                ))
            } else {
                Ok(())
            }
        }
        _ => Err(format!("release {v} has an invalid status")),
    }
}
