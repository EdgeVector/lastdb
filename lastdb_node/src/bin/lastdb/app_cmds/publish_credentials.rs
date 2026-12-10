//! Developer signing-key guard, publish API-key resolution, and registry HTTP transport.

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::profile::endpoints::{
    environment_for_registry_api_url, registry_api_url_for, Environment,
};
use serde_json::Value;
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
    if path
        .to_str()
        .is_some_and(|v| v.starts_with("lastsecrets://"))
    {
        return Err("dev key path does not accept a lastsecrets locator".into());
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

/// Request the GitHub Actions OIDC token that lets the registry record this run. Returns `None`
/// outside Actions, without `id-token: write`, for a custom registry URL, or when the published
/// commit is not the workflow commit. A failed request warns and publishes without evidence.
async fn github_actions_ci_token(url: &str, sha: &str) -> Option<String> {
    let request_url = std::env::var("ACTIONS_ID_TOKEN_REQUEST_URL").ok()?;
    let request_token = std::env::var("ACTIONS_ID_TOKEN_REQUEST_TOKEN").ok()?;
    if std::env::var("GITHUB_SHA").ok()?.as_str() != sha {
        return None;
    }
    let env = environment_for_registry_api_url(url)?;
    let audience = format!("lastdb-app-registry:{}", env.as_str());
    match fetch_actions_token(&request_url, &request_token, &audience).await {
        Ok(token) => Some(token),
        Err(e) => {
            eprintln!("warning: GitHub Actions OIDC token unavailable; publishing without CI run evidence: {e}");
            None
        }
    }
}

async fn fetch_actions_token(
    request_url: &str,
    request_token: &str,
    audience: &str,
) -> Result<String, String> {
    let mut endpoint =
        reqwest::Url::parse(request_url).map_err(|_| "invalid OIDC request URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("OIDC request URL must use HTTPS".into());
    }
    endpoint.query_pairs_mut().append_pair("audience", audience);
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct HTTP client: {e}"))?
        .get(endpoint)
        .timeout(Duration::from_secs(20))
        .bearer_auth(request_token)
        .send()
        .await
        .map_err(|e| format!("OIDC token request failed: {}", e.without_url()))?;
    if !resp.status().is_success() {
        return Err(format!(
            "OIDC token request returned HTTP {}",
            resp.status()
        ));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("OIDC token response is not JSON: {}", e.without_url()))?;
    body["value"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| "OIDC token response has no value".to_owned())
}

pub(super) async fn post_publish(
    url: &str,
    api_key: &str,
    key_source: &str,
    payload: &Value,
) -> Result<Value, String> {
    let mut req: lastdb_cloud_api::registry::PublishAppRequest =
        serde_json::from_value(payload.clone())
            .map_err(|e| format!("publish payload does not match contract: {e}"))?;
    req.ci_token = github_actions_ci_token(url, &req.sha).await;
    let endpoint = reqwest::Url::parse(&format!(
        "{}{}",
        url.trim_end_matches('/'),
        lastdb_cloud_api::registry::REGISTRY_APPS_PATH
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
        .json(&req)
        .send()
        .await
        .map_err(|e| format!("registry publish request failed: {}", e.without_url()))?;
    let body = read_registry_json(
        "registry publish",
        resp,
        &endpoint,
        key_source,
        Some((url, api_key, payload)),
    )
    .await?;
    let _: lastdb_cloud_api::registry::PublishAppResponse = serde_json::from_value(body.clone())
        .map_err(|e| format!("registry publish response did not match contract: {e}"))?;
    Ok(body)
}

pub(super) async fn get_owned_app(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
) -> Result<(lastdb_cloud_api::registry::OwnerAppResponse, Value), String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let endpoint = reqwest::Url::parse(&format!(
        "{}{}/{app_id}",
        url.trim_end_matches('/'),
        lastdb_cloud_api::registry::REGISTRY_APPS_PATH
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
        .map_err(|e| format!("registry owner read failed: {}", e.without_url()))?;
    let value =
        read_registry_json("registry owner read", resp, &endpoint, key_source, None).await?;
    let owned = serde_json::from_value(value.clone())
        .map_err(|e| format!("registry owner response did not match contract: {e}"))?;
    Ok((owned, value))
}

pub(super) async fn read_registry_json(
    action: &str,
    resp: reqwest::Response,
    endpoint: &reqwest::Url,
    key_source: &str,
    publish: Option<(&str, &str, &Value)>,
) -> Result<Value, String> {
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
    if !status.is_success() {
        let error = format_registry_error(action, status.as_u16(), &bytes, key_source);
        if let Some((url, api_key, payload)) =
            publish.filter(|_| stale_publisher_key_response(status.as_u16(), &bytes))
        {
            return Err(stale_publisher_key_error(url, api_key, key_source, payload, error).await);
        }
        return Err(error);
    }
    serde_json::from_slice(&bytes).map_err(|e| format!("registry response was not valid JSON: {e}"))
}

fn stale_publisher_key_response(code: u16, bytes: &[u8]) -> bool {
    code == 409
        && serde_json::from_slice::<lastdb_cloud_api::auth::CloudApiError>(bytes)
            .ok()
            .is_some_and(|body| {
                body.error.as_deref() == Some("Use the current publisher key")
                    && body.check.as_deref() == Some("signature")
            })
}

async fn stale_publisher_key_error(
    url: &str,
    api_key: &str,
    key_source: &str,
    payload: &Value,
    error: String,
) -> String {
    let Some(app_id) = payload.get("app_id").and_then(Value::as_str) else {
        return error;
    };
    let Ok((owned, _)) = Box::pin(get_owned_app(url, api_key, key_source, app_id)).await else {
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

fn format_registry_error(action: &str, code: u16, bytes: &[u8], key_source: &str) -> String {
    let parsed = serde_json::from_slice::<lastdb_cloud_api::auth::CloudApiError>(bytes).ok();
    let is_payment = lastdb_node::cloud::is_payment_subscription_error(code, bytes)
        || (code == 403
            && parsed.as_ref().is_some_and(|v| {
                v.code.as_deref() == Some(lastdb_cloud_api::auth::PAID_ACCOUNT_REQUIRED_CODE)
                    || v.field.as_deref() == Some("payment.subscription")
            }));
    if is_payment {
        return format!(
            "{action} failed (HTTP 403, key from {key_source}): {}",
            lastdb_node::cloud::PAYMENT_REQUIRED_MESSAGE
        );
    }
    let detail = parsed.and_then(|v| {
        v.error
            .or(v.message)
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
    });
    let auth_ctx = matches!(code, 401 | 403)
        .then(|| format!(", key from {key_source}"))
        .unwrap_or_default();
    detail.map_or_else(
        || format!("{action} failed with HTTP status {code}{auth_ctx}"),
        |msg| format!("{action} failed (HTTP {code}{auth_ctx}): {msg}"),
    )
}
