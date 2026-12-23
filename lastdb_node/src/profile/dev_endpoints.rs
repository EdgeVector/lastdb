//! Runtime loader for `Environment::Dev` endpoints and pinned release keys.
//!
//! A discarded config keeps a field-and-rule reason and none of the supplied values.

use std::env::VarError;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde::Deserialize;

use super::endpoints::gen;
use super::{paths, private_fs, url_norm};

const DEV_CONFIG_ENV_JSON: &str = "LASTDB_DEV_ENVIRONMENTS_JSON";
const DEV_CONFIG_ENV_FILE: &str = "LASTDB_DEV_ENVIRONMENTS_FILE";
const MAX_DEV_CONFIG_BYTES: usize = 64 * 1024;

const REASON_JSON_UTF8: &str = "LASTDB_DEV_ENVIRONMENTS_JSON invalid_utf8";
const REASON_JSON_LIMIT: &str = "LASTDB_DEV_ENVIRONMENTS_JSON exceeds_size_limit";
const REASON_FILE_UTF8: &str = "dev_endpoints_file invalid_utf8";
const REASON_FILE_PRIVATE: &str = "dev_endpoints_file unreadable_or_not_mode_0600";
const REASON_FILE_UNRESOLVED: &str = "LASTDB_DEV_ENVIRONMENTS_FILE unresolved";
const REASON_INVALID_JSON: &str = "invalid_json";
const REASON_NOT_OBJECT: &str = "not_an_object";
const REASON_FIELD_TYPES: &str = "invalid_field_types";

pub(super) struct DevEndpoints {
    pub(super) cloud_api: &'static str,
    pub(super) billing_page: &'static str,
    pub(super) registry_index: &'static str,
    pub(super) registry_api: &'static str,
    pub(super) registry_list_keys: &'static [&'static str],
    pub(super) node_index: &'static str,
    pub(super) mailbox_origin: &'static str,
    pub(super) direct_r2_read_origin: &'static str,
    pub(super) node_release_keys: &'static [&'static str],
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawDevEndpoints {
    cloud_api: Option<String>,
    billing_page: Option<String>,
    registry_index: Option<String>,
    registry_api: Option<String>,
    registry_list_keys: Vec<String>,
    registry_list_key: Option<String>,
    registry_list_key_shared_with_prod: bool,
    node_index: Option<String>,
    mailbox_origin: Option<String>,
    direct_r2_read_origin: Option<String>,
    node_release_keys: Vec<String>,
}

struct DevState {
    endpoints: Option<DevEndpoints>,
    rejection: Option<String>,
}

enum ConfigSource {
    Absent,
    Rejected(String),
    Text(String),
}

enum LocatedFile {
    Absent,
    Rejected(String),
    Path(PathBuf),
}

enum ParsedDev {
    Ready(DevEndpoints),
    Absent,
    Rejected(String),
}

static DEV_STATE: OnceLock<DevState> = OnceLock::new();

pub(super) fn get() -> Option<&'static DevEndpoints> {
    DEV_STATE.get_or_init(load).endpoints.as_ref()
}

pub(super) fn rejection() -> Option<&'static str> {
    DEV_STATE.get_or_init(load).rejection.as_deref()
}

pub(super) fn attach_dev_rejection(selected: bool, message: &str, reason: Option<&str>) -> String {
    match (selected, reason) {
        (true, Some(reason)) => format!("{message}; runtime DEV config was rejected: {reason}"),
        _ => message.to_owned(),
    }
}

fn load() -> DevState {
    match load_raw() {
        ConfigSource::Absent => DevState {
            endpoints: None,
            rejection: None,
        },
        ConfigSource::Rejected(reason) => DevState {
            endpoints: None,
            rejection: Some(reason),
        },
        ConfigSource::Text(raw) => state_from_parsed(parse_dev_endpoints(&raw)),
    }
}

fn state_from_parsed(parsed: ParsedDev) -> DevState {
    match parsed {
        ParsedDev::Ready(endpoints) => DevState {
            endpoints: Some(endpoints),
            rejection: None,
        },
        ParsedDev::Absent => DevState {
            endpoints: None,
            rejection: None,
        },
        ParsedDev::Rejected(reason) => DevState {
            endpoints: None,
            rejection: Some(reason),
        },
    }
}

fn load_raw() -> ConfigSource {
    if let Some(source) = source_from_json_var(std::env::var(DEV_CONFIG_ENV_JSON)) {
        return source;
    }
    match locate_config_file() {
        LocatedFile::Absent => ConfigSource::Absent,
        LocatedFile::Rejected(reason) => ConfigSource::Rejected(reason),
        LocatedFile::Path(path) => read_config_file(&path),
    }
}

fn source_from_json_var(result: Result<String, VarError>) -> Option<ConfigSource> {
    match result {
        Ok(raw) => {
            if raw.len() > MAX_DEV_CONFIG_BYTES {
                tracing::warn!(
                    "{DEV_CONFIG_ENV_JSON} exceeds {MAX_DEV_CONFIG_BYTES} byte limit; ignoring runtime DEV config"
                );
                return Some(ConfigSource::Rejected(REASON_JSON_LIMIT.to_owned()));
            }
            let trimmed = raw.trim();
            Some(if trimmed.is_empty() {
                ConfigSource::Absent
            } else {
                ConfigSource::Text(trimmed.to_owned())
            })
        }
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(_)) => {
            tracing::warn!("{DEV_CONFIG_ENV_JSON} is not valid UTF-8; ignoring runtime DEV config");
            Some(ConfigSource::Rejected(REASON_JSON_UTF8.to_owned()))
        }
    }
}

fn locate_config_file() -> LocatedFile {
    if let Some(raw) = std::env::var_os(DEV_CONFIG_ENV_FILE) {
        return locate_explicit_file(&raw);
    }
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        });
    match base {
        Some(base) => LocatedFile::Path(base.join("lastdb").join("dev-environments.json")),
        None => LocatedFile::Absent,
    }
}

fn locate_explicit_file(raw: &std::ffi::OsStr) -> LocatedFile {
    if raw.is_empty() {
        return LocatedFile::Absent;
    }
    match paths::expand_tilde_path(raw) {
        Ok(path) => LocatedFile::Path(path),
        Err(error) => LocatedFile::Rejected(unresolved_file_reason(&error)),
    }
}

fn unresolved_file_reason(error: &str) -> String {
    tracing::warn!("{DEV_CONFIG_ENV_FILE} could not be resolved: {error}");
    REASON_FILE_UNRESOLVED.to_owned()
}

fn read_config_file(path: &Path) -> ConfigSource {
    match private_fs::read_file_limited(path, MAX_DEV_CONFIG_BYTES, true) {
        Ok(Some(bytes)) => source_from_file_bytes(path, &bytes),
        Ok(None) => ConfigSource::Absent,
        Err(error) => {
            tracing::warn!(
                "failed to read DEV endpoints file {} (must be a private mode-0600 file): {error}",
                path.display()
            );
            ConfigSource::Rejected(REASON_FILE_PRIVATE.to_owned())
        }
    }
}

fn source_from_file_bytes(path: &Path, bytes: &[u8]) -> ConfigSource {
    let Ok(text) = std::str::from_utf8(bytes) else {
        tracing::warn!(
            "DEV endpoints file {} is not valid UTF-8; ignoring",
            path.display()
        );
        return ConfigSource::Rejected(REASON_FILE_UTF8.to_owned());
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        ConfigSource::Absent
    } else {
        ConfigSource::Text(text.to_owned())
    }
}

fn matches_prod_url(candidate: &str) -> bool {
    url_norm::collides_with_prod_urls(
        candidate,
        &[
            gen::PROD_CLOUD_API,
            gen::PROD_REGISTRY_INDEX,
            gen::PROD_REGISTRY_API,
            gen::PROD_NODE_INDEX,
            gen::PROD_MAILBOX_ORIGIN,
        ],
    )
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
    gen::PROD_REGISTRY_LIST_KEYS
        .iter()
        .any(|prod| same_key(key, prod.trim()))
        || matches_prod_node_key(key)
}

fn matches_prod_node_key(candidate: &str) -> bool {
    gen::PROD_NODE_RELEASE_KEYS
        .iter()
        .any(|prod| same_key(candidate.trim(), prod.trim()))
}

fn validate_dev_url(field: &str, value: Option<&str>) -> Result<(), String> {
    let Some(trimmed) = value.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let normalized = match url_norm::validate_https_dev_url(trimmed) {
        Ok(norm) => norm,
        Err(rule) => {
            tracing::warn!("runtime DEV endpoint '{field}' failed URL validation ({rule}); rejecting DEV config");
            return Err(format!("{field} {rule}"));
        }
    };
    if matches_prod_url(&normalized) {
        tracing::warn!(
            "runtime DEV endpoint '{field}' collides with a compiled-in PROD URL; rejecting DEV config"
        );
        return Err(format!("{field} equals_prod_url"));
    }
    Ok(())
}

fn validate_parsed_dev_endpoints(parsed: &RawDevEndpoints) -> Result<(), String> {
    for (field, url) in [
        ("cloud_api", parsed.cloud_api.as_deref()),
        ("billing_page", parsed.billing_page.as_deref()),
        ("registry_index", parsed.registry_index.as_deref()),
        ("registry_api", parsed.registry_api.as_deref()),
        ("node_index", parsed.node_index.as_deref()),
        ("mailbox_origin", parsed.mailbox_origin.as_deref()),
        (
            "direct_r2_read_origin",
            parsed.direct_r2_read_origin.as_deref(),
        ),
    ] {
        validate_dev_url(field, url)?;
    }
    if let Some(index) = parsed.registry_list_keys.iter().position(|key| {
        matches_prod_key(key)
            && !(parsed.registry_list_key_shared_with_prod
                && gen::PROD_REGISTRY_LIST_KEYS
                    .first()
                    .is_some_and(|prod| same_key(key.trim(), prod.trim()))
                && !matches_prod_node_key(key))
    }) {
        tracing::warn!(
            "runtime DEV configuration reuses a compiled-in PROD public key; rejecting DEV config"
        );
        return Err(format!("registry_list_keys[{index}] equals_prod_key"));
    }
    if let Some(index) = parsed
        .node_release_keys
        .iter()
        .position(|key| matches_prod_key(key))
    {
        tracing::warn!(
            "runtime DEV configuration reuses a compiled-in PROD public key; rejecting DEV config"
        );
        return Err(format!("node_release_keys[{index}] equals_prod_key"));
    }
    Ok(())
}

fn leak_normalized_url(value: Option<&str>) -> &'static str {
    value
        .and_then(url_norm::normalize_http_url)
        .filter(|s| !s.is_empty())
        .map_or("", |s| Box::leak(s.into_boxed_str()))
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

fn parse_dev_endpoints(raw: &str) -> ParsedDev {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        tracing::warn!("runtime DEV environments configuration is not valid JSON");
        return ParsedDev::Rejected(REASON_INVALID_JSON.to_owned());
    };
    let entry = if let Some(envs) = value.get("environments") {
        let Some(dev) = envs.get("dev") else {
            return ParsedDev::Absent;
        };
        dev.clone()
    } else if value.is_object() {
        value
    } else {
        tracing::warn!("runtime DEV environments configuration must be a JSON object");
        return ParsedDev::Rejected(REASON_NOT_OBJECT.to_owned());
    };
    if entry.is_null() {
        return ParsedDev::Absent;
    }
    let Ok(mut parsed) = serde_json::from_value::<RawDevEndpoints>(entry) else {
        tracing::warn!("runtime DEV environments configuration has invalid field types");
        return ParsedDev::Rejected(REASON_FIELD_TYPES.to_owned());
    };
    // Older deployed DEV profiles named the one active registry key.
    if let Some(active) = parsed.registry_list_key.take() {
        if parsed.registry_list_keys.is_empty() {
            parsed.registry_list_keys.push(active);
        } else if !same_key(&parsed.registry_list_keys[0], &active) {
            return ParsedDev::Rejected("conflicting registry keys".to_owned());
        }
    }
    if let Err(reason) = validate_parsed_dev_endpoints(&parsed) {
        return ParsedDev::Rejected(reason);
    }
    ParsedDev::Ready(DevEndpoints {
        cloud_api: leak_normalized_url(parsed.cloud_api.as_deref()),
        billing_page: leak_normalized_url(parsed.billing_page.as_deref()),
        registry_index: leak_normalized_url(parsed.registry_index.as_deref()),
        registry_api: leak_normalized_url(parsed.registry_api.as_deref()),
        registry_list_keys: leak_release_keys(&parsed.registry_list_keys),
        node_index: leak_normalized_url(parsed.node_index.as_deref()),
        mailbox_origin: leak_normalized_url(parsed.mailbox_origin.as_deref()),
        direct_r2_read_origin: leak_normalized_url(parsed.direct_r2_read_origin.as_deref()),
        node_release_keys: leak_release_keys(&parsed.node_release_keys),
    })
}
