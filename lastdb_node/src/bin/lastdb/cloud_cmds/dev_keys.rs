//! Developer API keys on LastDB Cloud: issue, list, revoke, and the publishing credential.
use super::account::{clean_str, decode_ok, exchange, load_cloud_session, CloudSession};
use lastdb_api::cli::developer::DevKeyRowJson;
use lastdb_cloud_api::route::{
    DeveloperKeysCreateRoute, DeveloperKeysListRoute, DeveloperKeysRevokeRoute,
};
use lastdb_node::cloud::{
    developer_key_prefix, is_valid_developer_key, is_valid_key_prefix,
    remove_saved_developer_key_if_prefix, split_api_key_tag,
};
use lastdb_node::profile::endpoints::Environment;
use reqwest::Method;
use std::path::Path;
use zeroize::Zeroizing;

pub(super) use super::dev_key_cmds::run_developer_key;

pub(crate) struct IssuedDeveloperKey {
    pub raw: Zeroizing<String>,
    pub prefix: String,
    /// When LastDB Cloud created the key, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    pub env: Environment,
}

pub(super) fn issue_developer_key(
    session: &CloudSession,
    delegate_key: Option<&str>,
    app_id: Option<&str>,
) -> Result<IssuedDeveloperKey, String> {
    let payload = lastdb_cloud_api::auth::DeveloperKeyCreateRequest {
        delegate_key: delegate_key.map(str::to_owned),
        app_id: app_id.map(str::to_owned),
    };
    let (status, body) = crate::block_on(
        "developer key create",
        exchange(
            session,
            Method::POST,
            lastdb_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            Some(&payload),
        ),
    )?;
    let parsed = match lastdb_cloud_api::decode::decode_json_reply::<DeveloperKeysCreateRoute>(
        status, &body,
    ) {
        Ok(parsed) => parsed,
        Err(refusal)
            if refusal.code()
                == Some(lastdb_cloud_api::error::CloudErrorCode::PaidAccountRequired) =>
        {
            return Err(
                "this Cloud account cannot issue a developer API key. For the App Registry alpha, confirm the enrollment for this account. For paid publishing, run 'lastdb cloud payment checkout'".into(),
            );
        }
        Err(refusal) => {
            return Err(lastdb_node::cloud::describe_cloud_refusal(
                "developer key create",
                &refusal,
            ));
        }
    };
    let raw_key = Zeroizing::new(clean_str(&parsed.key, "key", "developer key create")?);
    let prefix = clean_str(&parsed.prefix, "prefix", "developer key create")?;
    let created_at_ms = epoch_secs_to_ms(parsed.created_at);
    if !is_valid_developer_key(&raw_key)
        || developer_key_prefix(&raw_key).as_deref() != Some(prefix.as_str())
    {
        return Err("developer key create returned an invalid API key or mismatched prefix".into());
    }
    if delegate_key.is_some() && parsed.delegate_key.as_deref() != delegate_key {
        return Err(revoke_unbound_key(
            session,
            &prefix,
            "LastDB Cloud did not bind delegate_key on the developer API key; upgrade LastDB Cloud first",
        ));
    }
    if app_id.is_some() && parsed.app_id.as_deref() != app_id {
        return Err(revoke_unbound_key(
            session,
            &prefix,
            "LastDB Cloud did not bind app_id scope on the developer API key; upgrade LastDB Cloud first",
        ));
    }
    Ok(IssuedDeveloperKey {
        raw: raw_key,
        prefix,
        created_at_ms,
        env: session.env,
    })
}

fn revoke_unbound_key(session: &CloudSession, prefix: &str, reason: &str) -> String {
    if developer_key_prefix(&session.api_key).as_deref() == Some(prefix) {
        return format!("{reason} (unbound key {prefix} matches active session key)");
    }
    match revoke_developer_key(session, prefix) {
        Ok(()) => format!("{reason}; revoked the unbound key {prefix}"),
        Err(revoke_err) => format!(
            "{reason}; best-effort revocation of unbound key {prefix} failed ({revoke_err}); revoke it manually with 'lastdb cloud developer-key revoke {prefix}'"
        ),
    }
}

/// A LastDB Cloud time in Unix seconds as milliseconds since the Unix epoch. A time before the
/// epoch is 0.
fn epoch_secs_to_ms(secs: i64) -> u64 {
    u64::try_from(secs).unwrap_or(0).saturating_mul(1000)
}

pub(crate) fn issue_bound_developer_key(
    home: &Path,
    delegate_key: Option<&str>,
    app_id: Option<&str>,
) -> Result<IssuedDeveloperKey, String> {
    let session = load_cloud_session(home)?;
    issue_developer_key(&session, delegate_key, app_id)
}

pub(crate) fn list_developer_keys_for_home(
    home: &Path,
) -> Result<(Environment, Vec<DevKeyRowJson>), String> {
    let session = load_cloud_session(home)?;
    let keys = fetch_developer_key_rows(&session)?;
    Ok((session.env, keys))
}

pub(crate) fn normalize_developer_key_prefix(
    raw_prefix: &str,
    list_cmd: &str,
) -> Result<String, String> {
    let trimmed = raw_prefix.trim();
    let (tag, hex) = split_api_key_tag(trimmed)
        .map(|(tag, rest)| (tag, rest.strip_suffix("...").unwrap_or(rest)))
        .filter(|(_, hex)| hex.len() == 10 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| {
            format!(
                "invalid developer key prefix — expected 'ldc_<10 hex>' or 'ldc_<10 hex>...' (older keys: 'em_<10 hex>') from '{list_cmd}'"
            )
        })?;
    Ok(format!("{tag}{hex}..."))
}

pub(crate) fn revoke_developer_key_for_home(
    home: &Path,
    raw_prefix: &str,
) -> Result<(Environment, String, bool), String> {
    let prefix = normalize_developer_key_prefix(raw_prefix, "lastdb app publish-key list")?;
    let session = load_cloud_session(home)?;
    let removed_saved = revoke_normalized_developer_key(home, &session, &prefix)?;
    Ok((session.env, prefix, removed_saved))
}

/// The saved LastDB Cloud session for `target_env`. Reads local state only.
fn publishing_session(home: &Path, target_env: Environment) -> Result<CloudSession, String> {
    let session = load_cloud_session(home)?;
    if session.env != target_env {
        return Err(
            "the connected LastDB Cloud account does not match the publish environment".into(),
        );
    }
    Ok(session)
}

/// What `lastdb app publish --check` reports for the connected account. It reads
/// local state only and issues no key.
pub(crate) fn check_publishing_account(
    home: &Path,
    target_env: Environment,
) -> Result<String, String> {
    let session = publishing_session(home, target_env)?;
    Ok(session
        .expected_account_id
        .unwrap_or_else(|| "account id not recorded".to_owned()))
}

pub(crate) fn with_publishing_credential<T>(
    home: &Path,
    target_env: Environment,
    publish: impl FnOnce(&str) -> Result<T, String>,
) -> Result<T, String> {
    let session = publishing_session(home, target_env)?;
    let credential = issue_developer_key(&session, None, None)?;
    let result = publish(credential.raw.as_str());
    if let Err(error) = revoke_developer_key(&session, &credential.prefix) {
        eprintln!(
            "warning: could not revoke the temporary publishing key {}: {error}; run 'lastdb cloud developer-key revoke {}'",
            credential.prefix, credential.prefix
        );
    }
    result
}

pub(super) fn fetch_developer_key_rows(
    session: &CloudSession,
) -> Result<Vec<DevKeyRowJson>, String> {
    let (status, body) = crate::block_on(
        "developer key list",
        exchange(
            session,
            Method::GET,
            lastdb_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            None::<&()>,
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::DeveloperKeyListResponse =
        decode_ok::<DeveloperKeysListRoute>(status, &body, "developer key list")?;
    let mut keys = Vec::with_capacity(parsed.keys.len());
    for row in parsed.keys {
        let prefix = clean_str(&row.prefix, "prefix", "developer key list")?;
        if !is_valid_key_prefix(&prefix) {
            return Err("developer key list returned an invalid key prefix".into());
        }
        let delegate_key = row
            .delegate_key
            .as_deref()
            .map(|k| clean_str(k, "delegate_key", "developer key list"))
            .transpose()?;
        let app_id = row
            .app_id
            .as_deref()
            .map(|a| clean_str(a, "app_id", "developer key list"))
            .transpose()?;
        keys.push(DevKeyRowJson {
            prefix,
            created_at_ms: epoch_secs_to_ms(row.created_at),
            last_used_at_ms: row.last_used_at.map(epoch_secs_to_ms),
            is_active: row.is_active,
            delegate_key,
            app_id,
        });
    }
    Ok(keys)
}

pub(super) fn revoke_normalized_developer_key(
    home: &Path,
    session: &CloudSession,
    prefix: &str,
) -> Result<bool, String> {
    if developer_key_prefix(&session.api_key).as_deref() == Some(prefix) {
        return Err("refusing to revoke this home's active cloud backup credential".into());
    }
    revoke_developer_key(session, prefix)?;
    let removed_saved_key = match remove_saved_developer_key_if_prefix(home, prefix) {
        Ok(removed) => removed,
        Err(warn_msg) => {
            eprintln!("warning: {warn_msg}");
            false
        }
    };
    Ok(removed_saved_key)
}

fn revoke_developer_key(session: &CloudSession, prefix: &str) -> Result<(), String> {
    let payload = lastdb_cloud_api::auth::DeveloperKeyRevokeRequest {
        prefix: prefix.to_owned(),
    };
    let (status, body) = crate::block_on(
        "developer key revoke",
        exchange(
            session,
            Method::DELETE,
            lastdb_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            Some(&payload),
        ),
    )?;
    let _: lastdb_cloud_api::auth::DeveloperKeyRevokeResponse =
        decode_ok::<DeveloperKeysRevokeRoute>(status, &body, "developer key revoke")?;
    Ok(())
}
