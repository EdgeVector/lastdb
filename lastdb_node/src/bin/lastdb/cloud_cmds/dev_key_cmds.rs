//! The `lastdb cloud developer-key {create,list,revoke}` commands and their output. The
//! cloud calls are in `dev_keys`.
use super::account::CloudSession;
use super::dev_keys::{
    fetch_developer_key_rows, issue_developer_key, normalize_developer_key_prefix,
    revoke_normalized_developer_key, IssuedDeveloperKey,
};
use super::{print_pretty_json, CloudDeveloperKeyCommand};
use lastdb_node::cloud::save_developer_key;
use serde::Serialize;
use std::path::Path;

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
