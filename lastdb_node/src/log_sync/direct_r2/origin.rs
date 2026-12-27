//! Resolve and optionally install the DEV direct-R2 read origin.
//!
//! Embedded/FFI installs a process-scoped origin so an iOS/macOS app does not
//! need `LASTDB_DIRECT_R2_READ_ORIGIN` or a home-directory DEV profile file.

use std::sync::Mutex;

static EMBEDDED_ORIGIN: Mutex<Option<String>> = Mutex::new(None);

/// Install the read origin for this process (embedded/FFI). Replaces any prior value.
///
/// # Errors
/// The origin is not a dedicated HTTPS origin.
pub fn install_embedded_read_origin(origin: &str) -> Result<String, String> {
    let normalized = validate_read_origin(origin)?;
    let mut guard = EMBEDDED_ORIGIN
        .lock()
        .map_err(|_| "direct R2 read origin lock is poisoned")?;
    *guard = Some(normalized.clone());
    Ok(normalized)
}

/// Clear the embedded/FFI read origin installed by [`install_embedded_read_origin`].
pub fn clear_embedded_read_origin() {
    if let Ok(mut guard) = EMBEDDED_ORIGIN.lock() {
        *guard = None;
    }
}

/// True when an embedded/FFI read origin is currently installed.
#[must_use]
pub fn embedded_read_origin_installed() -> bool {
    EMBEDDED_ORIGIN
        .lock()
        .ok()
        .is_some_and(|guard| guard.as_ref().is_some_and(|value| !value.is_empty()))
}

/// Resolve the configured DEV direct R2 read origin from runtime config.
///
/// Order: embedded/FFI install, `LASTDB_DIRECT_R2_READ_ORIGIN`, then
/// `direct_r2_read_origin` in the runtime DEV environments profile.
///
/// # Errors
/// Fails when no DEV direct R2 read origin is configured or the value is not a
/// valid HTTPS origin.
pub fn dev_read_origin() -> Result<String, String> {
    if let Ok(guard) = EMBEDDED_ORIGIN.lock() {
        if let Some(origin) = guard.as_ref().filter(|value| !value.is_empty()) {
            return Ok(origin.clone());
        }
    }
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

fn validate_read_origin(raw: &str) -> Result<String, String> {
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
