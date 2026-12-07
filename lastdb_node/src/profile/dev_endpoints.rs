//! Runtime loader for `Environment::Dev` endpoints and pinned release keys.

use std::path::PathBuf;
use std::sync::OnceLock;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde::Deserialize;

use super::endpoints::gen;
use super::{paths, private_fs};

const DEV_CONFIG_ENV_JSON: &str = "LASTDB_DEV_ENVIRONMENTS_JSON";
const DEV_CONFIG_ENV_FILE: &str = "LASTDB_DEV_ENVIRONMENTS_FILE";
const MAX_DEV_CONFIG_BYTES: usize = 64 * 1024;

pub(super) struct DevEndpoints {
    pub(super) exemem_api: &'static str,
    pub(super) registry_index: &'static str,
    pub(super) registry_api: &'static str,
    pub(super) registry_list_key: &'static str,
    pub(super) node_index: &'static str,
    pub(super) mailbox_origin: &'static str,
    pub(super) node_release_keys: &'static [&'static str],
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawDevEndpoints {
    exemem_api: Option<String>,
    registry_index: Option<String>,
    registry_api: Option<String>,
    registry_list_key: Option<String>,
    registry_list_key_shared_with_prod: bool,
    node_index: Option<String>,
    mailbox_origin: Option<String>,
    node_release_keys: Vec<String>,
}

static DEV_ENDPOINTS: OnceLock<Option<DevEndpoints>> = OnceLock::new();
static REJECTION: OnceLock<&'static str> = OnceLock::new();

#[must_use]
pub fn rejection() -> Option<&'static str> {
    let _ = get();
    REJECTION.get().copied()
}

pub(super) fn get() -> Option<&'static DevEndpoints> {
    DEV_ENDPOINTS.get_or_init(load).as_ref()
}

fn load() -> Option<DevEndpoints> {
    let raw = load_raw()?;
    parse_dev_endpoints(&raw)
}

fn load_raw() -> Option<String> {
    match std::env::var(DEV_CONFIG_ENV_JSON) {
        Ok(raw) => {
            let trimmed = raw.trim();
            return (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(std::env::VarError::NotUnicode(_)) => {
            tracing::warn!("{DEV_CONFIG_ENV_JSON} is not valid UTF-8; ignoring runtime DEV config");
            return None;
        }
    }
    let path = resolve_config_path()?;
    match private_fs::read_file_limited(&path, MAX_DEV_CONFIG_BYTES, true) {
        Ok(Some(bytes)) => {
            let Ok(text) = String::from_utf8(bytes) else {
                tracing::warn!(
                    "DEV endpoints file {} is not valid UTF-8; ignoring",
                    path.display()
                );
                return None;
            };
            (!text.trim().is_empty()).then_some(text)
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(
                "failed to read DEV endpoints file {} (must be a private mode-0600 file): {error}",
                path.display()
            );
            None
        }
    }
}

fn resolve_config_path() -> Option<PathBuf> {
    if let Some(raw) = std::env::var_os(DEV_CONFIG_ENV_FILE) {
        if raw.is_empty() {
            return None;
        }
        return match paths::expand_tilde_path(&raw) {
            Ok(path) => Some(path),
            Err(error) => {
                tracing::warn!("{DEV_CONFIG_ENV_FILE} could not be resolved: {error}");
                None
            }
        };
    }
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })?;
    Some(base.join("lastdb").join("dev-environments.json"))
}

fn matches_prod_url(candidate: &str) -> bool {
    let norm = candidate.trim().trim_end_matches('/');
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    for prod in [
        gen::PROD_EXEMEM_API,
        gen::PROD_REGISTRY_INDEX,
        gen::PROD_REGISTRY_API,
        gen::PROD_NODE_INDEX,
        gen::PROD_MAILBOX_ORIGIN,
    ] {
        let prod_norm = prod.trim().trim_end_matches('/');
        if prod_norm.is_empty() {
            continue;
        }
        let prod_lower = prod_norm.to_ascii_lowercase();
        if lower == prod_lower
            || lower
                .strip_prefix(&prod_lower)
                .is_some_and(|rest| rest.starts_with('/'))
        {
            return true;
        }
    }
    false
}

fn same_key(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    match (BASE64.decode(left), BASE64.decode(right)) {
        (Ok(a), Ok(b)) => !a.is_empty() && a == b,
        _ => false,
    }
}

fn matches_prod_key(candidate: &str) -> bool {
    let key = candidate.trim();
    if key.is_empty() {
        return false;
    }
    same_key(key, gen::PROD_REGISTRY_LIST_KEY.trim()) || matches_prod_node_key(key)
}

fn matches_prod_node_key(candidate: &str) -> bool {
    gen::PROD_NODE_RELEASE_KEYS
        .iter()
        .any(|prod| same_key(candidate.trim(), prod.trim()))
}

fn validate_dev_url(field: &str, value: Option<&str>) -> Result<(), ()> {
    let Some(trimmed) = value.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let Some(after_scheme) = trimmed.strip_prefix("https://") else {
        tracing::warn!("runtime DEV endpoint '{field}' must use https://; rejecting DEV config");
        return Err(());
    };
    if after_scheme.is_empty() || after_scheme.starts_with('/') {
        tracing::warn!("runtime DEV endpoint '{field}' is missing a host; rejecting DEV config");
        return Err(());
    }
    if matches_prod_url(trimmed) {
        let _ = REJECTION.set("runtime DEV configuration collides with a compiled PROD endpoint");
        tracing::warn!(
            "runtime DEV endpoint '{field}' collides with a compiled-in PROD URL; rejecting DEV config"
        );
        return Err(());
    }
    Ok(())
}

fn validate_parsed_dev_endpoints(parsed: &RawDevEndpoints) -> bool {
    for (field, url) in [
        ("exemem_api", parsed.exemem_api.as_deref()),
        ("registry_index", parsed.registry_index.as_deref()),
        ("registry_api", parsed.registry_api.as_deref()),
        ("node_index", parsed.node_index.as_deref()),
        ("mailbox_origin", parsed.mailbox_origin.as_deref()),
    ] {
        if validate_dev_url(field, url).is_err() {
            return false;
        }
    }
    if parsed.registry_list_key.as_deref().is_some_and(|key| {
        matches_prod_key(key)
            && !(parsed.registry_list_key_shared_with_prod
                && same_key(key.trim(), gen::PROD_REGISTRY_LIST_KEY.trim())
                && !matches_prod_node_key(key))
    }) {
        let _=REJECTION.set("runtime DEV configuration rejected: registry_list_key reuses a compiled PROD public key");
        tracing::warn!(
            "runtime DEV registry_list_key reuses a compiled PROD public key; rejecting DEV config"
        );
        return false;
    }
    if parsed
        .node_release_keys
        .iter()
        .any(|key| matches_prod_key(key))
    {
        let _=REJECTION.set("runtime DEV configuration rejected: node_release_keys reuses a compiled PROD public key");
        tracing::warn!(
            "runtime DEV configuration reuses a compiled-in PROD public key; rejecting DEV config"
        );
        return false;
    }
    true
}

fn leak_non_empty(value: Option<&str>) -> &'static str {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or("", |s| Box::leak(s.to_owned().into_boxed_str()))
}

fn leak_release_keys(values: &[String]) -> &'static [&'static str] {
    let leaked: Vec<&'static str> = values
        .iter()
        .filter_map(|raw| {
            let trimmed = raw.trim();
            (!trimmed.is_empty()).then(|| &*Box::leak(trimmed.to_owned().into_boxed_str()))
        })
        .collect();
    if leaked.is_empty() {
        &[]
    } else {
        Box::leak(leaked.into_boxed_slice())
    }
}

fn parse_dev_endpoints(raw: &str) -> Option<DevEndpoints> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        let _ = REJECTION.set("runtime DEV environments configuration is not valid JSON");
        tracing::warn!("runtime DEV environments configuration is not valid JSON");
        return None;
    };
    let entry = if let Some(envs) = value.get("environments") {
        envs.get("dev")?.clone()
    } else if value.is_object() {
        value
    } else {
        tracing::warn!("runtime DEV environments configuration must be a JSON object");
        return None;
    };
    if entry.is_null() {
        return None;
    }
    let Ok(parsed) = serde_json::from_value::<RawDevEndpoints>(entry) else {
        let _ = REJECTION.set("runtime DEV environments configuration has invalid field types");
        tracing::warn!("runtime DEV environments configuration has invalid field types");
        return None;
    };
    if !validate_parsed_dev_endpoints(&parsed) {
        return None;
    }
    Some(DevEndpoints {
        exemem_api: leak_non_empty(parsed.exemem_api.as_deref()),
        registry_index: leak_non_empty(parsed.registry_index.as_deref()),
        registry_api: leak_non_empty(parsed.registry_api.as_deref()),
        registry_list_key: leak_non_empty(parsed.registry_list_key.as_deref()),
        node_index: leak_non_empty(parsed.node_index.as_deref()),
        mailbox_origin: leak_non_empty(parsed.mailbox_origin.as_deref()),
        node_release_keys: leak_release_keys(&parsed.node_release_keys),
    })
}
