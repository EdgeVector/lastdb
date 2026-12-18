//! Developer signing-key guard, publish API-key resolution, and registry HTTP transport.

use super::registry_not_found::app_not_found;
use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_cloud_api::decode::CloudReplyError;
use lastdb_cloud_api::error::CloudErrorCode;
use lastdb_cloud_api::route::{RegistryInspectRoute, RegistryPublishRoute, Route};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use lastdb_node::profile::endpoints::{
    environment_for_registry_api_url, registry_api_url_for, Environment,
};
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;
use zeroize::Zeroizing;

const MAX_DEV_KEY_BYTES: u64 = 256;

pub(super) struct RegistryAuth<'a> {
    pub(super) env: Option<&'a str>,
    pub(super) api_key: Option<&'a str>,
    pub(super) registry_url: Option<&'a str>,
}

pub(super) struct RegistryTarget {
    pub(super) home_env: Option<Environment>,
    pub(super) target_env: Environment,
    pub(super) url: String,
    pub(super) native_registry: bool,
}

fn load_dev_key(path: &Path) -> Result<SigningKey, String> {
    if path == Path::new("-") {
        let mut raw = Zeroizing::new(Vec::new());
        io::stdin()
            .lock()
            .take(MAX_DEV_KEY_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|_| "failed to read the publisher signing key")?;
        if raw.len() as u64 > MAX_DEV_KEY_BYTES {
            return Err("publisher signing key exceeds size limit".into());
        }
        return parse_dev_key(&raw);
    }
    let raw = lastdb_node::offline_home::read_private_named(
        path,
        MAX_DEV_KEY_BYTES,
        "dev key must be a private regular owner file (chmod 600)",
        "dev key exceeds size limit",
    )
    .map_err(|err| format!("{err} ({})", path.display()))?
    .ok_or_else(|| format!("failed to open dev key {}: not found", path.display()))?;
    parse_dev_key(&raw)
}

fn parse_dev_key(raw: &[u8]) -> Result<SigningKey, String> {
    let text = std::str::from_utf8(raw).map_err(|_| "publisher signing key is not UTF-8")?;
    let decoded = Zeroizing::new(
        BASE64
            .decode(text.trim())
            .map_err(|_| "publisher signing key is not valid base64")?,
    );
    let secret: Zeroizing<[u8; 32]> = decoded
        .as_slice()
        .try_into()
        .map(Zeroizing::new)
        .map_err(|_| "publisher signing key is not a 32-byte Ed25519 secret")?;
    Ok(SigningKey::from_bytes(&secret))
}

/// The key that signs the listing: the node's own publisher key, derived from the home's
/// identity, or the key named with `--key-file`. No file in the home and no environment
/// changes the choice.
pub(super) fn publisher_signing_key(
    home: &Path,
    key_file: Option<&Path>,
) -> Result<SigningKey, String> {
    match key_file {
        Some(path) => load_dev_key(path),
        None => lastdb_node::cloud::app_publisher_signing_key(home),
    }
}

/// Environment variables that carry a developer API key, in the order they
/// are read.
const API_KEY_ENV_VARS: [&str; 1] = ["LASTDB_CLOUD_API_KEY"];

/// The first non-empty developer API key in the environment, with the name of
/// the variable that held it.
fn api_key_from_env() -> Option<(Zeroizing<String>, &'static str)> {
    API_KEY_ENV_VARS.into_iter().find_map(|name| {
        let value = Zeroizing::new(std::env::var(name).ok()?);
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| (Zeroizing::new(trimmed.to_owned()), name))
    })
}

pub(super) fn has_explicit_api_key(auth: &RegistryAuth<'_>) -> bool {
    auth.api_key.is_some_and(|k| !k.trim().is_empty()) || api_key_from_env().is_some()
}

pub(super) fn resolve_target(
    home: &Path,
    auth: &RegistryAuth<'_>,
) -> Result<RegistryTarget, String> {
    let flag_env = match auth.env {
        None => None,
        Some("dev") => Some(Environment::Dev),
        Some("prod") => Some(Environment::Prod),
        Some(_) => return Err("--env must be dev or prod".into()),
    };
    let home_env = lastdb_node::cloud::saved_cloud_environment(home)?;
    let explicit_env = Environment::explicit_from_env();
    if flag_env.is_none() && !has_explicit_api_key(auth) {
        if let (Some(explicit), Some(saved)) = (explicit_env, home_env) {
            if explicit != saved {
                return Err(format!(
                    "LASTDB_ENV={explicit} conflicts with saved {saved} cloud credentials in {} — \
                     pass --env {explicit} with --api-key, or unset LASTDB_ENV",
                    home.display()
                ));
            }
        }
    }
    let target_env = flag_env
        .or(explicit_env)
        .or(home_env)
        .unwrap_or(Environment::Prod);
    let url = resolve_registry_url(auth, target_env)?;
    let native_registry = home_env == Some(target_env)
        && url.trim_end_matches('/') == registry_api_url_for(target_env).trim_end_matches('/');
    Ok(RegistryTarget {
        home_env,
        target_env,
        url,
        native_registry,
    })
}

pub(super) fn resolve_registry_url(
    auth: &RegistryAuth<'_>,
    target_env: Environment,
) -> Result<String, String> {
    let non_empty = |s: &str| {
        let trimmed = s.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    };
    let explicit = auth.registry_url.and_then(non_empty).or_else(|| {
        std::env::var("LASTDB_APP_REGISTRY_URL")
            .ok()
            .and_then(|u| non_empty(&u))
    });
    let url = explicit.unwrap_or_else(|| registry_api_url_for(target_env).to_owned());
    if url.is_empty() {
        return Err(lastdb_node::profile::endpoints::dev_setting_not_configured(
            target_env,
            "registry API URL",
        ));
    }
    if !url.starts_with("https://") {
        return Err("registry URL must use HTTPS".into());
    }
    Ok(url)
}

pub(super) fn resolve_publish_api_key(
    home: &Path,
    auth: &RegistryAuth<'_>,
    target: &RegistryTarget,
) -> Result<Option<(Zeroizing<String>, String)>, String> {
    if let Some(explicit) = auth.api_key.map(str::trim).filter(|k| !k.is_empty()) {
        return Ok(Some((
            Zeroizing::new(explicit.to_owned()),
            "--api-key".to_owned(),
        )));
    }
    if let Some((env_key, name)) = api_key_from_env() {
        return Ok(Some((env_key, name.to_owned())));
    }
    if let Some(saved_env) = target.home_env {
        if saved_env != target.target_env {
            return Err(format!(
                "saved home credentials belong to {saved_env}, \
                 but request targets {} — pass --api-key or set LASTDB_CLOUD_API_KEY for {}",
                target.target_env, target.target_env
            ));
        }
        if let Some(url_env) =
            environment_for_registry_api_url(&target.url).filter(|&e| e != saved_env)
        {
            return Err(format!(
                "saved home credentials belong to {saved_env}, \
                 but registry URL belongs to {url_env} — pass --api-key or set LASTDB_CLOUD_API_KEY for {url_env}"
            ));
        }
    }
    if let Some(dev_key) = lastdb_node::cloud::load_saved_developer_key(home)? {
        let path = home.join(lastdb_node::cloud::DEVELOPER_API_KEY_FILE);
        return Ok(Some((dev_key, path.display().to_string())));
    }
    if target.native_registry {
        return Ok(None);
    }
    Err(
        "connect the LastDB home to LastDB Cloud, pass --api-key, or set LASTDB_CLOUD_API_KEY"
            .into(),
    )
}

pub(super) fn with_registry_credential<T>(
    home: &Path,
    auth: &RegistryAuth<'_>,
    target: &RegistryTarget,
    op: impl FnOnce(&str, &str) -> Result<T, String>,
) -> Result<T, String> {
    match resolve_publish_api_key(home, auth, target)? {
        Some((api_key, source)) => op(api_key.as_str(), &source),
        None => crate::cloud_cmds::with_publishing_credential(home, target.target_env, |api_key| {
            op(api_key, "connected LastDB Cloud account")
        }),
    }
}

pub(super) async fn post_publish(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
    req: &lastdb_cloud_api::registry::PublishAppRequest,
) -> Result<lastdb_cloud_api::registry::PublishAppResponse, String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let endpoint = reqwest::Url::parse(&format!(
        "{}{}",
        url.trim_end_matches('/'),
        lastdb_cloud_api::registry::REGISTRY_APP_RELEASES_PATH_TEMPLATE.replace("{app_id}", app_id)
    ))
    .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint.clone())
        .timeout(Duration::from_secs(120))
        .bearer_auth(api_key)
        .json(req)
        .send()
        .await
        .map_err(net_error::context("registry publish request", &endpoint))?;
    read_registry_json::<RegistryPublishRoute>(
        "registry publish",
        resp,
        &endpoint,
        key_source,
        Some((url, api_key, app_id)),
    )
    .await
}

pub(super) async fn get_owned_app(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
) -> Result<lastdb_cloud_api::registry::OwnerAppResponse, String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let endpoint = reqwest::Url::parse(&format!(
        "{}{}",
        url.trim_end_matches('/'),
        lastdb_cloud_api::registry::REGISTRY_APP_PATH_TEMPLATE.replace("{app_id}", app_id)
    ))
    .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .get(endpoint.clone())
        .timeout(Duration::from_secs(30))
        .bearer_auth(api_key)
        .send()
        .await
        .map_err(net_error::context("registry owner read", &endpoint))?;
    read_registry_json::<RegistryInspectRoute>(
        "registry owner read",
        resp,
        &endpoint,
        key_source,
        None,
    )
    .await
}

/// Read a registry reply as its contract type. `publish` is `(url, api_key, app_id)`
/// of a publish, so a stale-key refusal can name the current publisher key.
pub(super) async fn read_registry_json<R: Route>(
    action: &str,
    resp: reqwest::Response,
    endpoint: &reqwest::Url,
    key_source: &str,
    publish: Option<(&str, &str, &str)>,
) -> Result<R::Reply, String>
where
    R::Reply: serde::de::DeserializeOwned,
{
    if resp.status().is_redirection() || resp.url() != endpoint {
        return Err(format!("{action} request redirected unexpectedly"));
    }
    let status = resp.status();
    let bytes = lastdb_node::cloud_backup_client::read_bounded_bytes(
        resp,
        lastdb_cloud_api::registry::MAX_REGISTRY_JSON_BYTES as u64,
    )
    .await
    .map_err(|e| format!("failed to read registry response: {e}"))?;
    let refusal = match lastdb_cloud_api::decode::decode_json_reply::<R>(status.as_u16(), &bytes) {
        Ok(reply) => return Ok(reply),
        Err(refusal) => refusal,
    };
    if let Some(app) = app_not_found(&refusal, endpoint) {
        return Err(format!(
            "{}{app}' is registered to this account ({action}, HTTP {})",
            super::APP_NOT_FOUND_PREFIX,
            status.as_u16()
        ));
    }
    let error = format_registry_error(action, &refusal, key_source);
    let stale = refusal.code() == Some(CloudErrorCode::StalePublisherKey);
    if let Some((url, api_key, app_id)) = publish.filter(|_| stale) {
        return Err(stale_publisher_key_error(url, api_key, key_source, app_id, error).await);
    }
    Err(error)
}

async fn stale_publisher_key_error(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
    error: String,
) -> String {
    let Ok(owned) = Box::pin(get_owned_app(url, api_key, key_source, app_id)).await else {
        return error;
    };
    let key = owned.metadata.publisher_key.as_str();
    if !valid_publisher_key(key) {
        return error;
    }
    format!("{error}; current publisher key: {key}")
}

fn valid_publisher_key(key: &str) -> bool {
    BASE64.decode(key).is_ok_and(|bytes| bytes.len() == 32)
}

/// A publish check name the registry may send: a short word, safe to print.
fn printable_check(name: &str) -> bool {
    name.len() <= 64 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// What a person reads for a registry refusal. The closed code decides; the registry's own
/// text is shown and never matched.
fn format_registry_error(action: &str, refusal: &CloudReplyError, key_source: &str) -> String {
    match refusal {
        CloudReplyError::Shape => format!("{action} response did not match contract"),
        CloudReplyError::Undeclared { status } => {
            format!("{action} failed with HTTP status {status}, key from {key_source}")
        }
        CloudReplyError::Refused { status, error } => {
            let text = match error.code {
                CloudErrorCode::PaidAccountRequired => {
                    Some(lastdb_node::cloud::PAYMENT_REQUIRED_MESSAGE)
                }
                _ => error.text(),
            };
            let code = error.code;
            let check = error
                .check
                .as_deref()
                .filter(|name| printable_check(name))
                .map(|name| format!(", check {name}"))
                .unwrap_or_default();
            text.map_or_else(
                || format!("{action} failed ({code}{check}, HTTP {status}, key from {key_source})"),
                |msg| {
                    format!(
                        "{action} failed ({code}{check}, HTTP {status}, key from {key_source}): {msg}"
                    )
                },
            )
        }
    }
}
