//! Developer API key management (`lastdb cloud developer-key {create,list,revoke}`).
use super::account::{clean_str, ensure_ok, exchange_json, load_cloud_session, CloudSession};
use super::{print_pretty_json, CloudDeveloperKeyCommand};
use lastdb_node::cloud::{
    developer_key_prefix, is_valid_developer_key, is_valid_key_prefix,
    remove_saved_developer_key_if_prefix, save_developer_key,
};
use lastdb_node::profile::endpoints::Environment;
use reqwest::Method;
use serde_json::{json, Value};
use std::path::Path;
use zeroize::Zeroizing;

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

struct DeveloperKey {
    raw: Zeroizing<String>,
    prefix: String,
    created_at: i64,
}

fn issue_developer_key(session: &CloudSession) -> Result<DeveloperKey, String> {
    let empty = serde_json::to_value(exemem_cloud_api::auth::EmptyRequest::default())
        .map_err(|_| "cannot encode developer key create request")?;
    let (status, body) = crate::block_on(
        "developer key create",
        exchange_json(
            session,
            Method::POST,
            exemem_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            Some(&empty),
        ),
    )?;
    if status == 403
        && body.get("code").and_then(Value::as_str)
            == Some(exemem_cloud_api::auth::PAID_ACCOUNT_REQUIRED_CODE)
    {
        return Err(
            "active paid cloud subscription required for developer API keys — run 'lastdb cloud payment checkout' first".into(),
        );
    }
    ensure_ok(status, &body, "developer key create")?;
    let parsed: exemem_cloud_api::auth::DeveloperKeyCreateResponse =
        serde_json::from_value(body)
            .map_err(|_| "developer key create response had unexpected shape")?;
    let raw_key = Zeroizing::new(clean_str(&parsed.key, "key", "developer key create")?);
    let prefix = clean_str(&parsed.prefix, "prefix", "developer key create")?;
    let created_at = parsed.created_at;
    if !is_valid_developer_key(&raw_key)
        || developer_key_prefix(&raw_key).as_deref() != Some(prefix.as_str())
    {
        return Err("developer key create returned an invalid API key or mismatched prefix".into());
    }
    Ok(DeveloperKey {
        raw: raw_key,
        prefix,
        created_at,
    })
}

pub(crate) fn with_publishing_credential<T>(
    home: &Path,
    target_env: Environment,
    publish: impl FnOnce(&str) -> Result<T, String>,
) -> Result<T, String> {
    let session = load_cloud_session(home)?;
    if session.env != target_env {
        return Err("the connected ExeMem account does not match the publish environment".into());
    }
    let credential = issue_developer_key(&session)?;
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
    let DeveloperKey {
        raw: raw_key,
        prefix,
        created_at,
    } = issue_developer_key(session)?;
    if save {
        let key_file = save_developer_key(home, &raw_key)?;
        if json {
            print_pretty_json(&json!({
                "ok": true, "saved": true, "key_file": key_file, "prefix": prefix,
                "created_at": created_at, "environment": session.env.as_str(),
            }));
        } else {
            println!(
                "Saved developer API key {prefix} to {} (created_at={created_at})",
                key_file.display()
            );
        }
        return Ok(());
    }
    if json {
        print_pretty_json(&json!({
            "ok": true, "saved": false, "key": raw_key.as_str(), "prefix": prefix,
            "created_at": created_at, "environment": session.env.as_str(),
        }));
    } else {
        println!("Key:        {}", raw_key.as_str());
        println!("Prefix:     {prefix}");
        println!("Created at: {created_at}");
    }
    Ok(())
}

fn dev_key_list(session: &CloudSession, json: bool) -> Result<(), String> {
    let (status, body) = crate::block_on(
        "developer key list",
        exchange_json(
            session,
            Method::GET,
            exemem_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            None,
        ),
    )?;
    ensure_ok(status, &body, "developer key list")?;
    let parsed: exemem_cloud_api::auth::DeveloperKeyListResponse = serde_json::from_value(body)
        .map_err(|_| "developer key list response had unexpected shape")?;
    let mut keys = Vec::with_capacity(parsed.keys.len());
    for row in parsed.keys {
        let prefix = clean_str(&row.prefix, "prefix", "developer key list")?;
        if !is_valid_key_prefix(&prefix) {
            return Err("developer key list returned an invalid key prefix".into());
        }
        keys.push(exemem_cloud_api::auth::DeveloperKeyRow {
            prefix,
            created_at: row.created_at,
            last_used_at: row.last_used_at,
            is_active: row.is_active,
        });
    }
    if json {
        print_pretty_json(&json!({
            "ok": true, "environment": session.env.as_str(), "keys": keys,
        }));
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
        println!(
            "{}\t{state}\tcreated_at={}\tlast_used_at={used}",
            item.prefix, item.created_at
        );
    }
    Ok(())
}

fn dev_key_revoke(
    home: &Path,
    session: &CloudSession,
    raw_prefix: &str,
    json: bool,
) -> Result<(), String> {
    let prefix = raw_prefix.trim();
    if !is_valid_key_prefix(prefix) {
        return Err(
            "invalid developer key prefix — expected 'em_<10 hex>...' from 'lastdb cloud developer-key list'".into(),
        );
    }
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
    if json {
        print_pretty_json(&json!({
            "ok": true, "prefix": prefix, "revoked": true,
            "removed_saved_key": removed_saved_key, "environment": session.env.as_str(),
        }));
    } else if removed_saved_key {
        println!("Revoked developer API key {prefix} and removed saved developer-api-key file.");
    } else {
        println!("Revoked developer API key {prefix}.");
    }
    Ok(())
}

fn revoke_developer_key(session: &CloudSession, prefix: &str) -> Result<(), String> {
    let payload = serde_json::to_value(exemem_cloud_api::auth::DeveloperKeyRevokeRequest {
        prefix: prefix.to_owned(),
    })
    .map_err(|_| "cannot encode revoke request")?;
    let (status, body) = crate::block_on(
        "developer key revoke",
        exchange_json(
            session,
            Method::DELETE,
            exemem_cloud_api::auth::DEVELOPER_API_KEYS_PATH,
            Some(&payload),
        ),
    )?;
    ensure_ok(status, &body, "developer key revoke")
}
