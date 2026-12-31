//! Direct sync for every database of a connected DEV home.
//! The host lock excludes another daemon.

use super::supervisor::DevSupervisor;
use crate::host::Host;
#[cfg(feature = "embedded")]
use crate::log_sync::sync_report::Ended;
#[cfg(feature = "embedded")]
use std::collections::BTreeMap;
use std::sync::{atomic::AtomicBool, Arc};
#[cfg(feature = "embedded")]
use std::time::Instant;

mod status;
mod turns;

/// The databases of a connected home. Each connects in its own first turn, so the node
/// serves before any of them has, and one that cannot connect holds up nothing else.
pub(crate) fn prepare(
    host: &Host,
    relay: &str,
    origin: Option<&str>,
) -> Result<DevSupervisor, String> {
    if !turns::connected(host, relay) {
        return Err("Direct Sync requires an active cloud connection for this home".into());
    }
    DevSupervisor::new(host, relay, origin)
}

/// Prepare the embedded supervisor once credentials exist on a marked home.
#[cfg(feature = "embedded")]
pub(crate) fn prepare_embedded(
    host: &Host,
    origin: Option<&str>,
) -> Result<Option<DevSupervisor>, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(None);
    }
    prepare(host, &super::startup::connection_url(host)?, origin).map(Some)
}

/// One sync of every database, going on until `until`. Every call is an explicit retry.
#[cfg(feature = "embedded")]
pub(crate) async fn sync_embedded(
    host: &Host,
    supervisor: &mut DevSupervisor,
    until: Instant,
) -> Result<BTreeMap<String, Ended>, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(BTreeMap::new());
    }
    if !turns::connected(host, supervisor.relay()) {
        return Err("Direct Sync requires an active cloud connection for this home".into());
    }
    Ok(turns::sync(host, supervisor, until).await)
}

pub(crate) async fn serve(host: Arc<Host>, stop: Arc<AtomicBool>) {
    turns::run(&host, &stop).await;
}
