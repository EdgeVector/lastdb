//! Mode-0600 store of owner private registry list prefixes, keyed by
//! `<env>:<account>` (legacy) and `<env>:<account>:<app_id>` (per-app).
//!
//! Install receipts and CLI output record non-secret `private:<env>:<account>` or
//! `private:<env>:<account>:<app_id>` locators instead of persisting raw
//! `/v1/lists/private/<32-hex>` URLs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::PathBuf;

use disk_format::dto_home::PrivateListsFile as StoredPrivateLists;
use lastdb_node::offline_home::read_private_named;
use lastdb_node::profile::endpoints::{registry_index_url_for, Environment};
use lastdb_node::profile::private_fs::write_private;

use super::{managed, str_err};

const STORE_FILE: &str = disk_format::layout::PRIVATE_LISTS_FILE;
const LOCK_FILE: &str = disk_format::layout::PRIVATE_LISTS_LOCK_FILE;
const MAX_STORE_BYTES: u64 = 65_536;
const PRIV_ERR: &str = "saved private registry lists file must be a private 0600 owner file";
const LIM_ERR: &str = "saved private registry lists file exceeds size limit";

#[must_use]
pub(crate) fn valid_private_prefix(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_owner_account(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

type PrivateListKey = (Environment, String, Option<String>);

fn format_locator(env: Environment, account: &str, app_id: Option<&str>) -> String {
    match app_id {
        Some(app) => format!("private:{env}:{account}:{app}"),
        None => format!("private:{env}:{account}"),
    }
}

#[must_use]
pub(crate) fn is_account_only_locator(raw: &str) -> bool {
    let Some(rest) = raw.strip_prefix("private:") else {
        return false;
    };
    let Some((env_raw, account)) = rest.split_once(':') else {
        return false;
    };
    !account.contains(':')
        && Environment::try_from_str(env_raw).is_ok()
        && valid_owner_account(account)
}

#[must_use]
pub(crate) fn private_index_url(env: Environment, prefix: &str) -> String {
    format!(
        "{}/private/{prefix}",
        registry_index_url_for(env).trim_end_matches('/')
    )
}

fn checked_private_index_url(env: Environment, prefix: &str) -> Result<String, String> {
    if registry_index_url_for(env).trim_end_matches('/').is_empty() {
        return Err(lastdb_node::profile::endpoints::dev_setting_not_configured(
            env,
            "registry index URL",
        ));
    }
    Ok(private_index_url(env, prefix))
}

fn store_path() -> Result<PathBuf, String> {
    Ok(managed::apps_root()?.join(STORE_FILE))
}

fn lock_store() -> Result<File, String> {
    let root = managed::apps_root()?;
    fs::create_dir_all(&root).map_err(str_err)?;
    let mut opts = File::options();
    opts.read(true).write(true).create(true).truncate(false);
    let file = opts.open(root.join(LOCK_FILE)).map_err(str_err)?;
    file.lock().map_err(str_err)?;
    Ok(file)
}

fn load_map() -> Result<BTreeMap<PrivateListKey, String>, String> {
    let path = store_path()?;
    let Some(raw) = read_private_named(&path, MAX_STORE_BYTES, PRIV_ERR, LIM_ERR)
        .map_err(|err| format!("{err} ({})", path.display()))?
    else {
        return Ok(BTreeMap::new());
    };
    let parsed: StoredPrivateLists = serde_json::from_slice(&raw)
        .map_err(|e| format!("invalid saved private registry lists file: {e}"))?;
    if parsed.version != disk_format::versions::PRIVATE_LISTS_VERSION {
        return Err(format!(
            "unsupported saved private registry lists version {}",
            parsed.version
        ));
    }
    let mut map = BTreeMap::new();
    for (key, prefix) in parsed.lists {
        let mut parts = key.split(':');
        let (Some(env_raw), Some(account), app_id, None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err("invalid key in saved private registry lists file".into());
        };
        let env = Environment::try_from_str(env_raw)
            .map_err(|_| "invalid environment in saved private registry lists file".to_owned())?;
        if !valid_owner_account(account)
            || app_id.is_some_and(|app| !super::valid_app_id(app))
            || !valid_private_prefix(&prefix)
        {
            return Err("invalid entry in saved private registry lists file".into());
        }
        map.insert((env, account.to_owned(), app_id.map(str::to_owned)), prefix);
    }
    Ok(map)
}

pub(crate) fn save_for_app(
    env: Environment,
    account: &str,
    app_id: Option<&str>,
    prefix: &str,
) -> Result<String, String> {
    if !valid_owner_account(account) {
        return Err("invalid registry owner account identifier".into());
    }
    if app_id.is_some_and(|app| !super::valid_app_id(app)) {
        return Err("invalid app_id for private registry list".into());
    }
    if !valid_private_prefix(prefix) {
        return Err("invalid 32-hex private registry list prefix".into());
    }
    let _lock = lock_store()?;
    let mut map = load_map()?;
    if let Some(app) = app_id {
        map.insert(
            (env, account.to_owned(), Some(app.to_owned())),
            prefix.to_owned(),
        );
        // Preserve any earlier account-level entry so existing legacy receipts
        // for a sibling app are never clobbered.
        if !map.contains_key(&(env, account.to_owned(), None)) {
            map.insert((env, account.to_owned(), None), prefix.to_owned());
        }
    } else {
        map.insert((env, account.to_owned(), None), prefix.to_owned());
    }
    let mut lists = BTreeMap::new();
    for ((entry_env, entry_account, entry_app), entry_prefix) in map {
        let key = match entry_app {
            Some(app) => format!("{entry_env}:{entry_account}:{app}"),
            None => format!("{entry_env}:{entry_account}"),
        };
        lists.insert(key, entry_prefix);
    }
    let encoded = serde_json::to_vec_pretty(&StoredPrivateLists {
        version: disk_format::versions::PRIVATE_LISTS_VERSION,
        lists,
    })
    .map_err(str_err)?;
    write_private(&store_path()?, &encoded).map_err(str_err)?;
    Ok(format_locator(env, account, app_id))
}

pub(super) fn resolve_locator(
    raw: &str,
    default_env: Environment,
) -> Result<(Environment, String, String), String> {
    const SYNTAX: &str = "invalid private list locator (expected 'private', 'private:<dev|prod>', 'private:<dev|prod>:<account>', or 'private:<dev|prod>:<account>:<app_id>')";
    let map = load_map()?;
    if raw == "private" {
        return resolve_for_env(&map, default_env);
    }
    let rest = raw.strip_prefix("private:").ok_or(SYNTAX)?;
    let mut parts = rest.split(':');
    let env_raw = parts.next().ok_or(SYNTAX)?;
    let env = Environment::try_from_str(env_raw).map_err(|_| SYNTAX.to_owned())?;
    let Some(account) = parts.next() else {
        return resolve_for_env(&map, env);
    };
    let app_id = parts.next();
    if parts.next().is_some()
        || !valid_owner_account(account)
        || app_id.is_some_and(|app| !super::valid_app_id(app))
    {
        return Err(SYNTAX.into());
    }
    if let Some(app) = app_id {
        if let Some(prefix) = map.get(&(env, account.to_owned(), Some(app.to_owned()))) {
            return Ok((
                env,
                format_locator(env, account, Some(app)),
                checked_private_index_url(env, prefix)?,
            ));
        }
        if let Some(prefix) = map.get(&(env, account.to_owned(), None)) {
            return Ok((
                env,
                format_locator(env, account, None),
                checked_private_index_url(env, prefix)?,
            ));
        }
        return Err(format!(
            "no saved private registry list for {env} account '{account}' app '{app}' — run 'lastdb app show {app} --env {env} --save' or 'lastdb app publish' first"
        ));
    }
    resolve_for_account(&map, env, account)
}

fn resolve_for_account(
    map: &BTreeMap<PrivateListKey, String>,
    env: Environment,
    account: &str,
) -> Result<(Environment, String, String), String> {
    if let Some(prefix) = map.get(&(env, account.to_owned(), None)) {
        return Ok((
            env,
            format_locator(env, account, None),
            checked_private_index_url(env, prefix)?,
        ));
    }
    let mut by_prefix: BTreeMap<&str, &str> = BTreeMap::new();
    for ((e, acc, app), prefix) in map {
        if *e == env && acc == account {
            if let Some(app_id) = app.as_deref() {
                by_prefix.entry(prefix.as_str()).or_insert(app_id);
            }
        }
    }
    let entries: Vec<(&str, &str)> = by_prefix.into_iter().collect();
    match entries.as_slice() {
        [] => Err(format!(
            "no saved private registry list for {env} account '{account}' — run 'lastdb app show <app> --env {env} --save' or 'lastdb app publish' first"
        )),
        [(prefix, app_id)] => Ok((
            env,
            format_locator(env, account, Some(app_id)),
            checked_private_index_url(env, prefix)?,
        )),
        many => {
            let mut choices: Vec<String> = many
                .iter()
                .map(|(_, app_id)| format_locator(env, account, Some(app_id)))
                .collect();
            choices.sort();
            Err(format!(
                "multiple saved {env} private registry lists for account '{account}' ({}); pass --index with one locator",
                choices.join(", ")
            ))
        }
    }
}

fn resolve_for_env(
    map: &BTreeMap<PrivateListKey, String>,
    env: Environment,
) -> Result<(Environment, String, String), String> {
    let mut by_prefix: BTreeMap<&str, (&str, Option<&str>)> = BTreeMap::new();
    for ((e, account, app), prefix) in map {
        if *e != env {
            continue;
        }
        let candidate = (account.as_str(), app.as_deref());
        by_prefix
            .entry(prefix.as_str())
            .and_modify(|existing| {
                if existing.1.is_none() && candidate.1.is_some() {
                    *existing = candidate;
                }
            })
            .or_insert(candidate);
    }
    let entries: Vec<(&str, (&str, Option<&str>))> = by_prefix.into_iter().collect();
    match entries.as_slice() {
        [] => Err(format!(
            "no saved private registry list for {env} — run 'lastdb app show <app> --env {env} --save' or 'lastdb app publish' first"
        )),
        [(prefix, (account, app))] => Ok((
            env,
            format_locator(env, account, *app),
            checked_private_index_url(env, prefix)?,
        )),
        many => {
            let mut choices: Vec<String> = many
                .iter()
                .map(|(_, (account, app))| format_locator(env, account, *app))
                .collect();
            choices.sort();
            Err(format!(
                "multiple saved {env} private registry lists ({}); pass --index with one locator",
                choices.join(", ")
            ))
        }
    }
}

pub(crate) fn saved_locator_for_app(
    env: Environment,
    account: &str,
    app_id: Option<&str>,
) -> Result<Option<String>, String> {
    if !valid_owner_account(account) || app_id.is_some_and(|app| !super::valid_app_id(app)) {
        return Ok(None);
    }
    let map = load_map()?;
    if let Some(app) = app_id {
        if map.contains_key(&(env, account.to_owned(), Some(app.to_owned()))) {
            return Ok(Some(format_locator(env, account, Some(app))));
        }
    }
    Ok(map
        .contains_key(&(env, account.to_owned(), None))
        .then(|| format_locator(env, account, None)))
}

pub(crate) fn saved_locators_for_env(
    env: Environment,
    preferred_account: Option<&str>,
) -> Result<Vec<String>, String> {
    let map = load_map()?;
    let pref = preferred_account.filter(|a| valid_owner_account(a));
    let mut seen_prefixes = BTreeSet::new();
    let mut locators = Vec::new();
    for want_pref in [true, false] {
        if want_pref && pref.is_none() {
            continue;
        }
        for want_app in [true, false] {
            for ((entry_env, account, app_id), prefix) in &map {
                if *entry_env != env
                    || (pref == Some(account.as_str())) != want_pref
                    || app_id.is_some() != want_app
                {
                    continue;
                }
                if seen_prefixes.insert(prefix.as_str()) {
                    locators.push(format_locator(env, account, app_id.as_deref()));
                }
            }
        }
    }
    Ok(locators)
}

/// Redact secret private-registry tokens in status/log output without modifying on-disk receipts.
#[must_use]
pub(crate) fn redact_locator(raw: &str) -> String {
    let trimmed = raw.trim();
    for scheme in ["lastdb-private://", "lastsecrets://"] {
        if trimmed.starts_with(scheme) {
            return format!("{scheme}[redacted]");
        }
    }
    let is_http = trimmed.starts_with("https://") || trimmed.starts_with("http://");
    let Some(pos) = raw.find("/private/") else {
        return raw.to_owned();
    };
    let after = &raw[pos + "/private/".len()..];
    let seg_len = after.find(['/', '?', '#']).unwrap_or(after.len());
    let segment = &after[..seg_len];
    if segment.is_empty() || segment == "[redacted]" {
        return raw.to_owned();
    }
    if !is_http && !valid_private_prefix(segment) {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len());
    out.push_str(&raw[..pos + "/private/".len()]);
    out.push_str("[redacted]");
    out.push_str(&after[seg_len..]);
    out
}
