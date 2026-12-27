//! Direct sync for every owned database of a connected DEV home.
//! The host lock excludes another daemon. Setup finishes before socket writes.

use super::supervisor::DevSupervisor;
use crate::host::Host;
use std::sync::{atomic::AtomicBool, Arc};

mod turns;

/// Confirm each owned database before serving requests.
pub(crate) async fn prepare(host: &Host, relay: &str) -> Result<DevSupervisor, String> {
    if !turns::connected(host, relay) {
        return Err("direct R2 requires an active DEV connection for this home".into());
    }
    DevSupervisor::prepare(host, relay).await
}

pub(crate) async fn serve(
    host: Arc<Host>,
    stop: Arc<AtomicBool>,
    supervisor: DevSupervisor,
) -> Result<(), String> {
    turns::run(&host, &stop, supervisor).await
}
