//! In-process catch-up. The shipping daemon re-execs; this runs only when
//! `embedded` is on, and it never calls `soft_restart::exec`.

use std::path::Path;
use std::sync::Arc;

use crate::host::Host;

#[cfg(feature = "embedded")]
fn clear() {
    crate::in_process::clear();
}

pub(super) fn boot_host(rt: &tokio::runtime::Runtime, home: &Path) -> Result<Arc<Host>, String> {
    let host = rt.block_on(async { Host::boot(home).await.map(Arc::new) })?;
    #[cfg(feature = "embedded")]
    {
        replay(rt, home, host, None)
    }
    #[cfg(not(feature = "embedded"))]
    rt.block_on(async {
        crate::log_sync::catch_up_at_start(&host).await;
        Ok(host)
    })
}

/// Boot with the host's seed, then the same startup catch-up as [`boot_host`].
#[cfg(feature = "embedded")]
pub(super) fn boot_host_with_seed(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    seed: &zeroize::Zeroizing<[u8; 32]>,
) -> Result<Arc<Host>, String> {
    let host =
        rt.block_on(async { Host::boot_with_seed(home, seed.clone()).await.map(Arc::new) })?;
    replay(rt, home, host, Some(seed))
}

/// Close the open store, open it again, and replay from the relay. A snapshot
/// installed beside a store is moved in by the next open. A store that is
/// still held is an error: this process does not re-exec.
#[cfg(feature = "embedded")]
pub(super) fn run(node: &super::Node) -> Result<(), String> {
    let home = node.home().to_path_buf();
    let seed = node.external_seed();
    let host = node.take_host()?;
    let host = reopen(node.runtime(), &home, host, seed.as_ref())?;
    let host = replay(node.runtime(), &home, host, seed.as_ref())?;
    node.install_host(host);
    clear();
    Ok(())
}

/// The startup catch-up, then the close-and-open the daemon does before it
/// serves, for each snapshot that is waiting to move in.
#[cfg(feature = "embedded")]
fn replay(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    host: Arc<Host>,
    seed: Option<&zeroize::Zeroizing<[u8; 32]>>,
) -> Result<Arc<Host>, String> {
    let host = rt.block_on(async {
        crate::log_sync::catch_up_at_start(&host).await;
        Ok::<_, String>(host)
    })?;
    let mut host = host;
    while crate::snapshot_move::take_waiting() {
        host = reopen(rt, home, host, seed)?;
        host = rt.block_on(async {
            crate::log_sync::catch_up_at_start(&host).await;
            Ok::<_, String>(host)
        })?;
    }
    Ok(host)
}

#[cfg(feature = "embedded")]
fn reopen(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    host: Arc<Host>,
    seed: Option<&zeroize::Zeroizing<[u8; 32]>>,
) -> Result<Arc<Host>, String> {
    let folders = host.store_folders();
    // A snapshot upload keeps its own handle to this host. The daemon aborts
    // that lane when it stops. Drop it before the store closes, or the close
    // waits on a handle this process still holds.
    rt.block_on(async {
        crate::log_sync::stop_snapshot_lane().await;
        host.shutdown_databases().await
    })?;
    drop(host);
    if !crate::snapshot_move::released(&folders) {
        return Err("a closed store is still held; the embedded node does not re-exec".into());
    }
    rt.block_on(async {
        match seed {
            Some(seed) => Host::boot_with_seed(home, seed.clone()).await.map(Arc::new),
            None => Host::boot(home).await.map(Arc::new),
        }
    })
}
