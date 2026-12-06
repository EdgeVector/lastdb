//! Runtime loader for `Environment::Dev` endpoints and pinned release keys.

use std::path::PathBuf;
use std::sync::OnceLock;

use serde::Deserialize;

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
    pub(super) node_release_keys: &'static [&'static str],
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawDevEndpoints {
    exemem_api: Option<String>,
    registry_index: Option<String>,
    registry_api: Option<String>,
    registry_list_key: Option<String>,
    node_index: Option<String>,
    node_release_keys: Vec<String>,
}

static DEV_ENDPOINTS: OnceLock<Option<DevEndpoints>> = OnceLock::new();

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
    match private_fs::read_file_limited(&path, MAX_DEV_CONFIG_BYTES, false) {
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
                "failed to read DEV endpoints file {}: {error}",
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
        tracing::warn!("runtime DEV environments configuration has invalid field types");
        return None;
    };
    Some(DevEndpoints {
        exemem_api: leak_non_empty(parsed.exemem_api.as_deref()),
        registry_index: leak_non_empty(parsed.registry_index.as_deref()),
        registry_api: leak_non_empty(parsed.registry_api.as_deref()),
        registry_list_key: leak_non_empty(parsed.registry_list_key.as_deref()),
        node_index: leak_non_empty(parsed.node_index.as_deref()),
        node_release_keys: leak_release_keys(&parsed.node_release_keys),
    })
}
