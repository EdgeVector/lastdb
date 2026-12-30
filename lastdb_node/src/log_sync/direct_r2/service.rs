//! Direct sync for every database of a connected DEV home.
//! The host lock excludes another daemon.

use super::supervisor::DevSupervisor;
use crate::host::Host;
use std::sync::{atomic::AtomicBool, Arc};

mod refused;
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
    prepare(host, super::startup::connection_url(host)?, origin).map(Some)
}

/// One embedded sync turn for every database. Every tick is an explicit retry.
#[cfg(feature = "embedded")]
pub(crate) async fn tick_embedded(
    host: &Host,
    supervisor: &mut DevSupervisor,
) -> Result<Vec<String>, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(Vec::new());
    }
    if !turns::connected(host, supervisor.relay()) {
        return Err("Direct Sync requires an active cloud connection for this home".into());
    }
    turns::one_round(host, supervisor).await
}

pub(crate) async fn serve(host: Arc<Host>, stop: Arc<AtomicBool>) {
    turns::run(&host, &stop).await;
}
