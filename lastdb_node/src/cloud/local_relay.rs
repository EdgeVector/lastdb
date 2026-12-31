//! The relay that Direct Sync of a home uses, which may be one on this machine.

use std::path::Path;
use std::sync::OnceLock;

use super::{explicit_relay_url, is_loopback_http_url, relay_base_url};
use crate::profile::endpoints::{cloud_api_url_for, Environment};

/// The relay on this machine that the embedded nodes of this process were opened with. It is
/// one for the process, as the environment is.
static OPENED: OnceLock<String> = OnceLock::new();

pub(super) fn opened() -> Option<String> {
    OPENED.get().cloned()
}

/// Use the relay `url` on this machine for every embedded node of this process.
#[cfg(feature = "embedded")]
pub(crate) fn open_with_local_relay(url: &str) -> Result<(), String> {
    let url = url.trim_end_matches('/');
    if OPENED.get_or_init(|| url.to_owned()) == url {
        Ok(())
    } else {
        Err("this process already uses another relay on this machine".into())
    }
}

/// The SDK explicitly selects a literal loopback relay for isolated developer nodes. An
/// embedded node selects one by the URL it is opened with.
pub(crate) fn local_development_relay() -> bool {
    if opened().is_some() {
        return true;
    }
    std::env::var("LASTDB_DEV_LOCAL_RELAY").as_deref() == Ok("1")
        && explicit_relay_url()
            .and_then(|url| {
                url.strip_prefix("http://")?
                    .parse::<std::net::SocketAddr>()
                    .ok()
            })
            .is_some_and(|addr| addr.ip().is_loopback() && addr.port() != 0)
}

/// The relay on this machine that `LASTDB_RELAY_URL` names. Direct Sync signs its requests to it
/// and reads its objects from it.
pub(crate) fn local_relay() -> Option<String> {
    let url = explicit_relay_url()?.trim_end_matches('/').to_owned();
    is_loopback_http_url(&url).then_some(url)
}

/// The local relay that counts this home as enrolled, with no cloud account.
pub(crate) fn local_owner_relay() -> Option<String> {
    local_development_relay().then(local_relay).flatten()
}

/// The relay of `home`: the one it names or is enrolled with, else the one of this environment.
pub(crate) fn direct_sync_relay(home: &Path) -> Option<String> {
    relay_base_url(home).or_else(|| {
        let url = cloud_api_url_for(Environment::from_env_or_prod());
        let url = url.trim().trim_end_matches('/');
        (!url.is_empty()).then(|| url.to_owned())
    })
}
