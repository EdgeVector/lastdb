//! Resolve the Direct Sync read origin of an environment.

use crate::profile::endpoints::Environment;

/// The read origin of the environment this process runs in.
///
/// # Errors
/// That environment has no read origin, or the value is not a valid HTTPS origin.
pub fn read_origin() -> Result<String, String> {
    read_origin_for(Environment::from_env_or_prod())
}

/// The read origin of `environment`. Only DEV takes a runtime override.
///
/// # Errors
/// The environment has no read origin, or the value is not a valid HTTPS origin.
pub(crate) fn read_origin_for(environment: Environment) -> Result<String, String> {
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
    let url = reqwest::Url::parse(trimmed).map_err(|_| "invalid direct R2 read origin")?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err("direct R2 reads require a dedicated HTTPS origin".into());
    }
    Ok(trimmed.to_owned())
}
