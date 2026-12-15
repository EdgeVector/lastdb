use std::sync::OnceLock;

pub(super) mod gen {
    include!(concat!(env!("OUT_DIR"), "/environments_generated.rs"));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Environment {
    Dev,
    Prod,
}

static EXPLICIT_ENV: OnceLock<Option<Environment>> = OnceLock::new();
static HOME_ENV: OnceLock<Environment> = OnceLock::new();

#[must_use]
pub fn registry_index_url_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_index),
        Environment::Prod => gen::PROD_REGISTRY_INDEX,
    }
}

#[must_use]
pub fn node_index_url_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.node_index),
        Environment::Prod => gen::PROD_NODE_INDEX,
    }
}

#[must_use]
pub fn node_release_keys_for(env: Environment) -> &'static [&'static str] {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or(&[], |d| d.node_release_keys),
        Environment::Prod => gen::PROD_NODE_RELEASE_KEYS,
    }
}

#[must_use]
pub fn registry_api_url_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_api),
        Environment::Prod => gen::PROD_REGISTRY_API,
    }
}

fn registry_request_base_for(env: Environment, path: &str) -> Result<String, String> {
    let base = registry_api_url_for(env).trim_end_matches('/');
    if base.is_empty() {
        return Err(dev_setting_not_configured(env, "registry API URL"));
    }
    if !base.starts_with("https://") {
        return Err("registry API URL must use HTTPS".into());
    }
    Ok(format!("{base}{path}"))
}

fn registry_list_api_base_for(env: Environment) -> String {
    let base = registry_api_url_for(env).trim_end_matches('/');
    if base.is_empty() {
        return String::new();
    }
    format!("{base}{}", lastdb_cloud_api::registry::list_base_path())
}

/// Keep official API list URLs on the existing receipt, cache, and tarball identity.
pub fn registry_list_identity_url(index_url: &str) -> Result<String, String> {
    let Some((env, prefix, ListOrigin::Api)) = registry_list_location(index_url) else {
        return Ok(index_url.to_owned());
    };
    let identity = registry_index_url_for(env).trim_end_matches('/');
    if identity.is_empty() {
        return Err(dev_setting_not_configured(env, "registry index URL"));
    }
    Ok(match prefix {
        Some(prefix) => format!("{identity}/private/{prefix}"),
        None => identity.to_owned(),
    })
}

/// Fetch stock lists through the current API without changing their stored source identity.
/// Explicit mirrors retain their configured address.
pub fn registry_list_request_base(index_url: &str) -> Result<String, String> {
    let Some((env, prefix, _)) = registry_list_location(index_url) else {
        return Ok(index_url.trim_end_matches('/').to_owned());
    };
    let path = if let Some(prefix) = prefix {
        lastdb_cloud_api::registry::private_list_base_path(prefix)
    } else {
        lastdb_cloud_api::registry::list_base_path().to_owned()
    };
    registry_request_base_for(env, &path)
}

/// Current signed rank endpoint; the configured object index remains its storage identity.
pub fn registry_rank_request_base_for(env: Environment) -> Result<String, String> {
    registry_request_base_for(env, lastdb_cloud_api::registry::rank_base_path())
}

/// Current signed node list endpoint, independent of its persistent object-store keys.
pub fn node_list_request_base_for(env: Environment) -> Result<String, String> {
    registry_request_base_for(env, lastdb_cloud_api::node_release::node_base_path())
}

#[must_use]
pub fn registry_list_key_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_list_key),
        Environment::Prod => gen::PROD_REGISTRY_LIST_KEY,
    }
}

pub fn set_home_environment(env: Environment) -> bool {
    *HOME_ENV.get_or_init(|| env) == env
}

fn matches_base(configured: &str, url: &str) -> bool {
    let base = configured.trim().trim_end_matches('/');
    if base.is_empty() {
        return false;
    }
    let candidate = url.trim().trim_end_matches('/');
    if let (Some(norm_base), Some(norm_url)) = (
        super::url_norm::normalize_http_url(base),
        super::url_norm::normalize_http_url(candidate),
    ) {
        return norm_base == norm_url;
    }
    !base.starts_with("http://")
        && !base.starts_with("https://")
        && !candidate.starts_with("http://")
        && !candidate.starts_with("https://")
        && base == candidate
}

#[must_use]
pub(crate) fn environment_for_cloud_api_url(api_url: &str) -> Option<Environment> {
    let url = api_url.trim().trim_end_matches('/');
    (!url.is_empty())
        .then(|| {
            [Environment::Prod, Environment::Dev]
                .into_iter()
                .find(|e| matches_base(cloud_api_url_for(*e), url))
        })
        .flatten()
}

#[must_use]
pub fn environment_for_registry_api_url(api_url: &str) -> Option<Environment> {
    let url = api_url.trim().trim_end_matches('/');
    (!url.is_empty())
        .then(|| {
            [Environment::Prod, Environment::Dev]
                .into_iter()
                .find(|e| matches_base(registry_api_url_for(*e), url))
        })
        .flatten()
}

enum ListOrigin {
    Storage,
    Api,
}

/// Both official URL forms identify the same signed list. Only an exact base
/// or a validated private suffix can select the environment's pinned key.
fn registry_list_location(index_url: &str) -> Option<(Environment, Option<&str>, ListOrigin)> {
    let trimmed_raw = index_url.trim().trim_end_matches('/');
    let norm_url =
        super::url_norm::normalize_http_url(trimmed_raw).unwrap_or_else(|| trimmed_raw.to_owned());
    for env in [Environment::Prod, Environment::Dev] {
        let api_base = registry_list_api_base_for(env);
        for (base, origin) in [
            (registry_index_url_for(env), ListOrigin::Storage),
            (api_base.as_str(), ListOrigin::Api),
        ] {
            let raw_base = base.trim().trim_end_matches('/');
            if raw_base.is_empty() {
                continue;
            }
            if matches_base(raw_base, trimmed_raw) {
                return Some((env, None, origin));
            }
            let norm_base = super::url_norm::normalize_http_url(raw_base)
                .unwrap_or_else(|| raw_base.to_owned());
            let Some(prefix) = norm_url
                .strip_prefix(&norm_base)
                .and_then(|s| s.strip_prefix("/private/"))
            else {
                continue;
            };
            if prefix.len() == 32
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                let start = trimmed_raw.len().checked_sub(prefix.len())?;
                let raw_slice = trimmed_raw.get(start..)?;
                if raw_slice == prefix {
                    return Some((env, Some(raw_slice), origin));
                }
            }
        }
    }
    None
}

#[must_use]
pub fn private_list_prefix_for(index_url: &str) -> Option<(Environment, &str)> {
    let (env, prefix, _) = registry_list_location(index_url)?;
    prefix.map(|prefix| (env, prefix))
}

#[must_use]
pub fn environment_for_registry_index_url(index_url: &str) -> Option<Environment> {
    registry_list_location(index_url).map(|(env, _, _)| env)
}

impl Environment {
    #[must_use]
    pub fn explicit_from_env() -> Option<Self> {
        *EXPLICIT_ENV.get_or_init(|| {
            let non_empty = |name| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
            let Some(raw) = non_empty("LASTDB_ENV").or_else(|| non_empty("LASTDB_CLOUD_ENV")) else {
                tracing::info!(
                    "LASTDB_ENV/LASTDB_CLOUD_ENV not set; using pinned home env or build default ({})",
                    Self::build_default()
                );
                return None;
            };
            if let Ok(env) = Self::try_from_str(raw.trim()) {
                Some(env)
            } else {
                tracing::error!(
                    "LASTDB_ENV/LASTDB_CLOUD_ENV has an unrecognized value; ignoring override"
                );
                None
            }
        })
    }

    /// Release-list environment for `lastdb upgrade` and `lastdb service`. Reads only
    /// `LASTDB_ENV` (never generic `ENVIRONMENT`, `LASTDB_CLOUD_ENV`, or the home cloud env)
    /// and fails closed on any unrecognized value instead of falling back to `dev`.
    pub fn for_upgrade() -> Result<Self, String> {
        let Some(raw) = std::env::var("LASTDB_ENV")
            .ok()
            .filter(|v| !v.trim().is_empty())
        else {
            return Ok(Self::Prod);
        };
        Self::try_from_str(raw.trim()).map_err(|_| {
            format!(
                "LASTDB_ENV has unrecognized value '{}'; expected 'prod' or 'dev'",
                raw.trim()
            )
        })
    }

    /// The environment the process was told to use (`LASTDB_ENV`, `--env`, or a pinned home),
    /// or `None` when nothing set one.
    #[must_use]
    pub fn from_env_or_pinned() -> Option<Self> {
        Self::explicit_from_env().or_else(|| HOME_ENV.get().copied())
    }

    #[must_use]
    pub fn from_env_or_prod() -> Self {
        Self::explicit_from_env()
            .or_else(|| HOME_ENV.get().copied())
            .unwrap_or(Self::Prod)
    }

    const fn build_default() -> Self {
        if cfg!(debug_assertions) {
            Self::Dev
        } else {
            Self::Prod
        }
    }

    pub fn try_from_str(raw: &str) -> Result<Self, &'static str> {
        match raw {
            "prod" | "production" => Ok(Self::Prod),
            "dev" | "development" => Ok(Self::Dev),
            _ => Err("unknown environment"),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Prod => "prod",
        }
    }
}

impl std::fmt::Display for Environment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[must_use]
pub fn cloud_api_url_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.cloud_api),
        Environment::Prod => gen::PROD_CLOUD_API,
    }
}

#[must_use]
pub fn mailbox_origin_for(env: Environment) -> &'static str {
    match env {
        Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.mailbox_origin),
        Environment::Prod => gen::PROD_MAILBOX_ORIGIN,
    }
}

/// Field and rule that caused the runtime DEV config to be discarded.
///
/// `None` when that config was absent or accepted. The text names a field and
/// a rule. It never includes a URL, a key, or any other configured value.
#[must_use]
pub(crate) fn rejected_dev_config_reason() -> Option<&'static str> {
    super::dev_endpoints::rejection()
}

/// Append the recorded DEV rejection when `env` is Dev and the config was discarded.
#[must_use]
pub fn note_rejected_dev_config(env: Environment, message: &str) -> String {
    if env == Environment::Dev {
        super::dev_endpoints::attach_dev_rejection(true, message, super::dev_endpoints::rejection())
    } else {
        message.to_owned()
    }
}

/// "... for {env} is not configured", plus a rejection note when one was recorded.
#[must_use]
pub fn dev_setting_not_configured(env: Environment, what: &str) -> String {
    let message = format!(
        "{what} for {env} is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)"
    );
    note_rejected_dev_config(env, &message)
}
