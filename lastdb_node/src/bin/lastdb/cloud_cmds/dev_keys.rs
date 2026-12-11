//! Developer API key management (`lastdb cloud developer-key {create,list,revoke}`).
use super::account::{api_error, clean_str, decode_ok, exchange, load_cloud_session, CloudSession};
use super::{print_pretty_json, CloudDeveloperKeyCommand};
use lastdb_node::cloud::{
    developer_key_prefix, is_valid_developer_key, is_valid_key_prefix,
    remove_saved_developer_key_if_prefix, save_developer_key, split_api_key_tag,
};
use lastdb_node::profile::endpoints::Environment;
use reqwest::Method;
use serde::Serialize;
use std::path::Path;
use zeroize::Zeroizing;

/// `lastdb cloud developer-key create --save --json`.
#[derive(Serialize)]
struct DevKeySavedJson<'a> {
    ok: bool,
    saved: bool,
    key_file: &'a Path,
    prefix: &'a str,
    created_at: i64,
    environment: &'a str,
}

/// `lastdb cloud developer-key create --json` without `--save`: the key itself is printed.
#[derive(Serialize)]
struct DevKeyShownJson<'a> {
    ok: bool,
    saved: bool,
    key: &'a str,
    prefix: &'a str,
    created_at: i64,
    environment: &'a str,
}

/// `lastdb cloud developer-key list --json`.
#[derive(Serialize)]
struct DevKeyListJson<'a> {
    ok: bool,
    environment: &'a str,
    keys: &'a [lastdb_cloud_api::auth::DeveloperKeyRow],
}

/// `lastdb cloud developer-key revoke --json`.
#[derive(Serialize)]
struct DevKeyRevokedJson<'a> {
    ok: bool,
    prefix: &'a str,
    revoked: bool,
    removed_saved_key: bool,
    environment: &'a str,
}

pub(super) fn run_developer_key(
    home: &Path,
    session: &CloudSession,
    action: &CloudDeveloperKeyCommand,
) -> Result<(), String> {
    match action {
        CloudDeveloperKeyCommand::Create { save, json } => {
            dev_key_create(home, session, *save, *json)
        }
        CloudDeveloperKeyCommand::List { json } => dev_key_list(session, *json),
        CloudDeveloperKeyCommand::Revoke { prefix, json } => {
            dev_key_revoke(home, session, prefix, *json)
        }
    }
}

pub(crate) struct IssuedDeveloperKey {
    pub raw: Zeroizing<String>,
    pub prefix: String,
    pub created_at: i64,
    pub env: Environment,
}

fn issue_developer_key(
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
    if status == 403
        && api_error(&body).and_then(|e| e.code).as_deref()
            == Some(lastdb_cloud_api::auth::PAID_ACCOUNT_REQUIRED_CODE)
    {
        return Err(
            "this Cloud account cannot issue a developer API key. For the App Registry alpha, confirm the enrollment for this account. For paid publishing, run 'lastdb cloud payment checkout'".into(),
        );
    }
    let parsed: lastdb_cloud_api::auth::DeveloperKeyCreateResponse =
        decode_ok(status, &body, "developer key create")?;
    let raw_key = Zeroizing::new(clean_str(&parsed.key, "key", "developer key create")?);
    let prefix = clean_str(&parsed.prefix, "prefix", "developer key create")?;
    let created_at = parsed.created_at;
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
        created_at,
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
) -> Result<(Environment, Vec<lastdb_cloud_api::auth::DeveloperKeyRow>), String> {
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

fn dev_key_create(
    home: &Path,
    session: &CloudSession,
    save: bool,
    json: bool,
) -> Result<(), String> {
    let IssuedDeveloperKey {
        raw: raw_key,
        prefix,
        created_at,
        ..
    } = issue_developer_key(session, None, None)?;
    if save {
        let key_file = save_developer_key(home, &raw_key)?;
        if json {
            print_pretty_json(&DevKeySavedJson {
                ok: true,
                saved: true,
                key_file: &key_file,
                prefix: &prefix,
                created_at,
                environment: session.env.as_str(),
            });
        } else {
            println!(
                "Saved developer API key {prefix} to {} (created_at={created_at})",
                key_file.display()
            );
        }
        return Ok(());
    }
    if json {
        print_pretty_json(&DevKeyShownJson {
            ok: true,
            saved: false,
            key: raw_key.as_str(),
            prefix: &prefix,
            created_at,
            environment: session.env.as_str(),
        });
    } else {
        println!("Key:        {}", raw_key.as_str());
        println!("Prefix:     {prefix}");
        println!("Created at: {created_at}");
    }
    Ok(())
}

fn fetch_developer_key_rows(
    session: &CloudSession,
) -> Result<Vec<lastdb_cloud_api::auth::DeveloperKeyRow>, String> {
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
        decode_ok(status, &body, "developer key list")?;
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
        keys.push(lastdb_cloud_api::auth::DeveloperKeyRow {
            prefix,
            created_at: row.created_at,
            last_used_at: row.last_used_at,
            is_active: row.is_active,
            delegate_key,
            app_id,
        });
    }
    Ok(keys)
}

fn dev_key_list(session: &CloudSession, json: bool) -> Result<(), String> {
    let keys = fetch_developer_key_rows(session)?;
    if json {
        print_pretty_json(&DevKeyListJson {
            ok: true,
            environment: session.env.as_str(),
            keys: &keys,
        });
        return Ok(());
    }
    if keys.is_empty() {
        println!("No developer API keys.");
        return Ok(());
    }
    for item in &keys {
        let state = if item.is_active { "active" } else { "revoked" };
        let used = item
            .last_used_at
            .map_or_else(|| "never".to_owned(), |ts| ts.to_string());
        let mut extras = String::new();
        if let Some(app_id) = item.app_id.as_deref() {
            extras.push_str("\tapp=");
            extras.push_str(app_id);
        }
        if let Some(delegate_key) = item.delegate_key.as_deref() {
            extras.push_str("\tdelegate=");
            extras.push_str(delegate_key);
        }
        println!(
            "{}\t{state}\tcreated_at={}\tlast_used_at={used}{extras}",
            item.prefix, item.created_at
        );
    }
    Ok(())
}

fn revoke_normalized_developer_key(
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

fn dev_key_revoke(
    home: &Path,
    session: &CloudSession,
    raw_prefix: &str,
    json: bool,
) -> Result<(), String> {
    let prefix = normalize_developer_key_prefix(raw_prefix, "lastdb cloud developer-key list")?;
    let removed_saved_key = revoke_normalized_developer_key(home, session, &prefix)?;
    if json {
        print_pretty_json(&DevKeyRevokedJson {
            ok: true,
            prefix: &prefix,
            revoked: true,
            removed_saved_key,
            environment: session.env.as_str(),
        });
    } else if removed_saved_key {
        println!("Revoked developer API key {prefix} and removed saved developer-api-key file.");
    } else {
        println!("Revoked developer API key {prefix}.");
    }
    Ok(())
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
        decode_ok(status, &body, "developer key revoke")?;
    Ok(())
}
