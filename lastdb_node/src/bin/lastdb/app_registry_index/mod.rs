//! Signed registry interface lists, rollback-safe caching, and node contract probing.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use app_identity_crypto::{key_id, verifying_key_from_base64, VerifyingKey};

mod command_names;
pub(crate) mod dependency_state;
pub(crate) mod dependency_transaction;
mod fetch_cache;
mod install_poll;
pub mod key_reads;
pub mod launch;
pub mod local_checkout;
pub mod managed;
mod managed_manifest;
mod managed_receipt_codec;
mod managed_recovery;
mod managed_tarball;
mod managed_tarball_extract;
mod managed_tarball_symlinks;

pub(crate) fn local_install_plan(
    source: &std::path::Path,
    app: &str,
) -> Result<serde_json::Value, String> {
    let plan = managed_manifest::InstallPlan::load(source, app)?;
    Ok(serde_json::json!({ "app": app, "install": plan }))
}

pub(crate) fn validate_local_install_links(
    source: &std::path::Path,
    app: &str,
) -> Result<(), String> {
    let plan = managed_manifest::InstallPlan::load(source, app)?;
    managed_manifest::validate_sources(source, &plan)
}
mod managed_steps;
mod place_schemas;
pub mod private_lists;
mod register_grant;
mod releases;
pub mod remove;
mod reserved;
mod retained_revocations;
mod transition;

pub(crate) use crate::uds_client::running_node;
pub use app_identity_crypto::{
    is_entry_revoked, matching_revocation, valid_app_id, valid_source, validate_channel,
    IncompatibleEntry, InterfaceList, ListEntry, LoadedInterfaceList, SignedAppKeyRotation,
    SignedAppRevocation,
};
pub use fetch_cache::{fetch_supported, fetch_supported_fresh};
pub(crate) use managed_manifest::read_manifest as read_checkout_manifest;
pub(crate) use place_schemas::place as place_manifest_schemas;
pub(crate) use place_schemas::place_installed as place_installed_schemas;
pub(crate) use place_schemas::portable_definition_id;
pub(crate) use register_grant::register_access;
pub(crate) use transition::{
    check_publisher, is_entry_revoked_with_rotations, matching_revocation_with_rotations,
};

pub const RECEIPT_FILE: &str = disk_format::layout::MANAGED_RECEIPT_FILE;
pub const DEFAULT_CHANNEL: &str = "stable";
pub const TRUST_KEY_ENV: &str = "LASTDB_REGISTRY_TRUST_KEY";
pub const NO_LIST_PREFIX: &str = "the registry has no ";

/// Prefix of the error for a list the registry does not have. The list bucket
/// answers 403 for a missing object because anonymous readers cannot list it.
pub(crate) const ABSENT: &str = "registry list is absent";

pub(crate) fn str_err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexLocation {
    Url {
        base: String,
        locator: Option<String>,
    },
    Dir(PathBuf),
}

impl IndexLocation {
    #[must_use]
    pub fn has_explicit_source(flag: Option<&str>) -> bool {
        flag.is_some_and(|s| !s.trim().is_empty())
            || std::env::var("LASTDB_REGISTRY_INDEX").is_ok_and(|s| !s.trim().is_empty())
    }

    #[must_use]
    pub fn raw_url_base(&self) -> Option<&str> {
        match self {
            Self::Url { base, .. } => Some(base.as_str()),
            Self::Dir(_) => None,
        }
    }

    pub(super) fn fetch_address(&self, channel: &str, api: u32) -> String {
        let path = app_identity_crypto::interface_list_path(channel, api);
        match self {
            Self::Url { base, .. } => format!("{base}/{path}"),
            Self::Dir(dir) => dir.join(path).display().to_string(),
        }
    }

    #[must_use]
    pub fn describe_interface(&self, channel: &str, api: u32) -> String {
        let path = app_identity_crypto::interface_list_path(channel, api);
        match self {
            Self::Url {
                locator: Some(loc), ..
            } => format!("{loc}/{path}"),
            Self::Url { base, .. } => {
                if let Some((env, _)) =
                    lastdb_node::profile::endpoints::private_list_prefix_for(base)
                {
                    format!("private:{env}/{path}")
                } else {
                    format!("{base}/{path}")
                }
            }
            Self::Dir(dir) => dir.join(path).display().to_string(),
        }
    }

    pub(super) async fn fetch_interface(
        &self,
        channel: &str,
        api: u32,
    ) -> Result<(Vec<u8>, Vec<u8>), String> {
        validate_channel(channel)?;
        let addr = self.fetch_address(channel, api);
        let shown = self.describe_interface(channel, api);
        let sig = format!("{addr}.sig");
        let shown_sig = format!("{shown}.sig");
        if matches!(self, Self::Dir(_)) {
            if !Path::new(&addr).exists() {
                return Err(format!("{ABSENT}: {shown}"));
            }
            let b = std::fs::read(&addr).map_err(|e| format!("{shown}: {e}"))?;
            let s = std::fs::read(&sig).map_err(|e| format!("{shown_sig}: {e}"))?;
            return Ok((b, s));
        }
        let Self::Url { base, .. } = self else {
            unreachable!()
        };
        if !base.starts_with("https://") {
            return Err("registry list URL must use HTTPS".into());
        }
        let client = registry_http_client()?;
        let bytes = fetch_url(client, &addr, &shown).await?;
        // A list without its signature is a failed read, not an absent list.
        let signature = fetch_url(client, &sig, &shown_sig)
            .await
            .map_err(|e| e.replacen(ABSENT, "registry list signature is missing", 1))?;
        Ok((bytes, signature))
    }

    pub fn resolve(
        flag: Option<&str>,
        env_override: Option<lastdb_node::profile::endpoints::Environment>,
    ) -> Result<Self, String> {
        let env = std::env::var("LASTDB_REGISTRY_INDEX").ok();
        let raw = flag
            .or(env.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let target_env = env_override
            .unwrap_or_else(lastdb_node::profile::endpoints::Environment::from_env_or_prod);
        // A configured default is the same kind of index location as an
        // explicit source. The production profile remains the pinned HTTPS
        // registry; CI can compile an owned signed directory as its default.
        let raw = raw
            .unwrap_or_else(|| lastdb_node::profile::endpoints::registry_index_url_for(target_env));
        let raw = raw.trim_end_matches('/');
        if raw.is_empty() {
            return Err(format!(
                "registry index URL for {target_env} is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)"
            ));
        }
        if raw == "private" || raw.starts_with("private:") {
            let (_resolved_env, locator, base) = private_lists::resolve_locator(raw, target_env)?;
            return Ok(Self::Url {
                base,
                locator: Some(locator),
            });
        }
        if raw.starts_with("lastsecrets://") {
            return Err(
                "registry index location does not accept a lastsecrets locator; run 'lastdb app show <app> --save' to save a private list locator"
                    .into(),
            );
        }
        if raw.starts_with("http://") || raw.starts_with("https://") {
            return Ok(Self::Url {
                base: raw.to_string(),
                locator: None,
            });
        }
        Ok(Self::Dir(PathBuf::from(
            raw.strip_prefix("file://").unwrap_or(raw),
        )))
    }
}

pub(crate) fn registry_http_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client);
    }
    // trace-egress: propagate (anonymous static registry list endpoint)
    let built = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(0)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(str_err)?;
    let _ = CLIENT.set(built);
    CLIENT.get().ok_or_else(|| "HTTP client unavailable".into())
}

async fn fetch_url(client: &reqwest::Client, url: &str, shown: &str) -> Result<Vec<u8>, String> {
    fetch_url_capped(
        client,
        url,
        shown,
        exemem_cloud_api::registry::MAX_INDEX_OBJECT_BYTES as u64,
    )
    .await
}

/// One GET with the registry's error shapes and a byte cap. A 403 or 404 is the
/// [`ABSENT`] error, because the bucket answers 403 for a missing object.
pub(crate) async fn fetch_url_capped(
    client: &reqwest::Client,
    url: &str,
    shown: &str,
    cap: u64,
) -> Result<Vec<u8>, String> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("GET {shown} failed: {}", e.without_url()))?;
    let code = resp.status().as_u16();
    if code == 403 || code == 404 {
        return Err(format!("{ABSENT}: GET {shown} returned {code}"));
    }
    if !resp.status().is_success() {
        return Err(format!("GET {shown} returned {code}"));
    }
    lastdb_node::cloud_backup_client::read_bounded_bytes(resp, cap)
        .await
        .map_err(|e| format!("GET {shown}: {e}"))
}

/// The client for a release archive. It is the registry client with one change:
/// it follows at most five redirects, and only to HTTPS, because a GitHub
/// release asset answers with a redirect to its asset host. The archive hash
/// is the check, not the host.
pub(crate) fn archive_http_client() -> Result<reqwest::Client, String> {
    // trace-egress: propagate (anonymous release archive download)
    reqwest::Client::builder()
        .timeout(Duration::from_secs(900))
        .pool_max_idle_per_host(0)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() >= 5 || attempt.url().scheme() != "https" {
                attempt.stop()
            } else {
                attempt.follow()
            }
        }))
        .build()
        .map_err(str_err)
}

pub fn resolve_list_trust_key(
    flag: Option<&str>,
    location: &IndexLocation,
    env_override: Option<lastdb_node::profile::endpoints::Environment>,
) -> Result<(VerifyingKey, String), String> {
    use lastdb_node::profile::endpoints::{
        environment_for_registry_index_url, registry_list_key_for, Environment,
    };
    let env = std::env::var(TRUST_KEY_ENV)
        .ok()
        .filter(|s| !s.trim().is_empty());
    if env.is_some() && !cfg!(debug_assertions) {
        return Err(format!(
            "{TRUST_KEY_ENV} is disabled in release builds; use the pinned registry key"
        ));
    }
    if (flag.is_some() || env.is_some())
        && std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1")
    {
        return Err("automated registry polls require the pinned registry key".into());
    }
    let (raw, what, note, tag) = if let Some(r) = flag {
        (r, "--trust-key", "--trust-key", "flag")
    } else if let Some(r) = env.as_deref() {
        (
            r,
            TRUST_KEY_ENV,
            "$LASTDB_REGISTRY_TRUST_KEY",
            "env:LASTDB_REGISTRY_TRUST_KEY",
        )
    } else {
        let target = match location {
            IndexLocation::Url { base, .. } => environment_for_registry_index_url(base)
                .or(env_override)
                .unwrap_or_else(Environment::from_env_or_prod),
            IndexLocation::Dir(_) => env_override.unwrap_or_else(Environment::from_env_or_prod),
        };
        let raw_key = registry_list_key_for(target);
        if raw_key.is_empty() {
            return Err(format!(
                "registry list key for {target} is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)"
            ));
        }
        let k = verifying_key_from_base64(raw_key).map_err(str_err)?;
        return Ok((k, format!("pinned:{}", key_id(&k))));
    };
    let raw = raw.trim();
    let text = if Path::new(raw).is_file() {
        std::fs::read_to_string(raw).map_err(|e| format!("{what}: failed to read {raw}: {e}"))?
    } else {
        raw.to_string()
    };
    let k = verifying_key_from_base64(text.trim())
        .map_err(|e| format!("{what} is not a valid base64 Ed25519 public key: {e:?}"))?;
    eprintln!("note: index trust key overridden by {note}");
    Ok((k, format!("{tag}:{}", key_id(&k))))
}

#[derive(Debug, Clone)]
pub struct Resolution {
    pub entry: ListEntry,
    pub index: String,
    pub raw_base: Option<String>,
    pub trust: String,
    pub tarball: Option<app_identity_crypto::RegistryTarballMeta>,
    pub key_rotations: Vec<SignedAppKeyRotation>,
    pub revocations: Vec<SignedAppRevocation>,
}
