//! Direct sync for every owned database of a connected DEV home.
//! The host lock excludes another daemon. Setup finishes before socket writes.

use super::supervisor::DevSupervisor;
use crate::host::Host;
#[cfg(feature = "embedded")]
use std::collections::HashSet;
use std::sync::{atomic::AtomicBool, Arc};

mod turns;

/// Confirm each owned database before serving requests.
pub(crate) async fn prepare(host: &Host, relay: &str) -> Result<DevSupervisor, String> {
    if !turns::connected(host, relay) {
        return Err("direct R2 requires an active DEV connection for this home".into());
    }
    DevSupervisor::prepare(host, relay).await
}

/// Prepare the embedded supervisor once credentials exist on a marked home.
#[cfg(feature = "embedded")]
pub(crate) async fn prepare_embedded(
    host: &Host,
    origin: Option<&str>,
) -> Result<Option<DevSupervisor>, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(None);
    }
    let relay = super::startup::connection_url(host)?;
    if !turns::connected(host, relay) {
        return Err("direct R2 requires an active DEV connection for this home".into());
    }
    DevSupervisor::prepare_from(host, relay, origin)
        .await
        .map(Some)
}

/// One embedded sync turn for every enrolled owned database.
#[cfg(feature = "embedded")]
pub(crate) async fn tick_embedded(
    host: &Host,
    supervisor: &mut DevSupervisor,
) -> Result<Vec<String>, String> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(Vec::new());
    }
    // Every tick is an explicit retry. A database that cannot enroll does not stop the others.
    supervisor.release_all();
    let failed = supervisor.sync_owned(host).await;
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(Vec::new());
    }
    if !turns::connected(host, supervisor.relay()) {
        return Err("direct R2 requires an active DEV connection for this home".into());
    }
    let ids = supervisor.ids();
    let empty = HashSet::new();
    turns::run_round(host, supervisor, &empty, &empty, true).await?;
    match failed.into_iter().next() {
        Some((_, error)) => Err(error),
        None => Ok(ids),
    }
}

pub(crate) async fn serve_pending(host: Arc<Host>, stop: Arc<AtomicBool>) -> Result<(), String> {
    turns::pending(&host, &stop).await
}

pub(crate) async fn serve(
    host: Arc<Host>,
    stop: Arc<AtomicBool>,
    supervisor: DevSupervisor,
) -> Result<(), String> {
    turns::run(&host, &stop, supervisor).await
}
