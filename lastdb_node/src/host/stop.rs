//! The end of a start that was told to stop before it served anything.

use std::path::Path;

use super::Host;
use crate::shutdown::stage;

/// End a start that received the stop signal before it served anything: no socket is bound and
/// no task runs, so the stores close and the receipt says so. The next start goes on with
/// what this one left (`log_sync::personal::catch_up`).
pub fn close_before_serving(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    host: &Host,
) -> Result<(), String> {
    stage("databases closed", || {
        rt.block_on(host.shutdown_databases())
    })
    .map_err(|error| format!("a store did not close: {error}"))?;
    stage("receipt written", || {
        super::write_shutdown_flush_receipt(home, os_compat::process_id(), host.process_start_ts)
            .map_err(|e| format!("could not write shutdown flush proof: {e}"))
    })?;
    println!("lastdbd: shutdown signal received before the node served, exiting");
    Ok(())
}
