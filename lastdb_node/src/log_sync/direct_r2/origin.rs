//! Resolve the Direct Sync read origin of an environment.

use crate::profile::endpoints::Environment;

/// The read origin of the environment this process runs in.
///
/// # Errors
/// That environment has no read origin, or the value is not a valid HTTPS origin.
pub fn read_origin() -> Result<String, String> {
    read_origin_for(Environment::from_env_or_prod())
}

/// The read origin of `environment`: the local relay when one is named, and only DEV takes any
/// other runtime override.
///
/// # Errors
/// The environment has no read origin, or the value is not a valid HTTPS origin.
pub(crate) fn read_origin_for(environment: Environment) -> Result<String, String> {
    if let Some(relay) = crate::cloud::local_relay() {
        return validate_read_origin(&relay);
    }
    if environment == Environment::Dev {
        return dev_read_origin();
    }
    let raw = crate::profile::endpoints::direct_r2_read_origin_for(environment);
    if raw.is_empty() {
        return Err(format!(
            "Direct Sync is not available for {environment}: no read origin"
        ));
    }
    validate_read_origin(raw)
}

/// Resolve the configured DEV direct R2 read origin from runtime config.
///
/// Checks `LASTDB_DIRECT_R2_READ_ORIGIN` first, then `direct_r2_read_origin`
/// in `LASTDB_DEV_ENVIRONMENTS_JSON` / `LASTDB_DEV_ENVIRONMENTS_FILE` /
/// `~/.config/lastdb/dev-environments.json`, then the DEV default in the
/// compiled environment profile.
///
/// # Errors
/// Fails when the DEV configuration was rejected or the value is not a
/// valid HTTPS origin.
pub fn dev_read_origin() -> Result<String, String> {
    let raw = std::env::var("LASTDB_DIRECT_R2_READ_ORIGIN")
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_owned())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            let configured = crate::profile::endpoints::direct_r2_read_origin_for(
                crate::profile::endpoints::Environment::Dev,
            )
            .trim()
            .trim_end_matches('/');
            (!configured.is_empty()).then(|| configured.to_owned())
        })
        .ok_or_else(|| {
            crate::profile::endpoints::dev_setting_not_configured(
                crate::profile::endpoints::Environment::Dev,
                "direct_r2_read_origin (or LASTDB_DIRECT_R2_READ_ORIGIN)",
            )
        })?;
    validate_read_origin(&raw)
}

pub(crate) fn validate_read_origin(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url = endpoint(trimmed).ok_or("direct R2 reads require a dedicated HTTPS origin")?;
    if url.path() != "/" {
        return Err("direct R2 reads require a dedicated HTTPS origin".into());
    }
    Ok(trimmed.to_owned())
}

/// A plain HTTPS address, or a plain HTTP one of this machine.
pub(super) fn endpoint(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    let plain = url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    let allowed = url.scheme() == "https" || crate::cloud::is_loopback_http_url(raw);
    (plain && allowed).then_some(url)
}
