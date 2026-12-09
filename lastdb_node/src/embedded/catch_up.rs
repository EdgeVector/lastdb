//! In-process catch-up. The shipping daemon re-execs; this runs only when
//! `embedded` is on, and it never calls `soft_restart::exec`.

use std::path::Path;
use std::sync::Arc;

use super::run_on_worker;
use crate::host::Host;

pub(super) fn boot_host(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    relay_url: Option<String>,
) -> Result<Arc<Host>, String> {
    let home_buf = home.to_path_buf();
    #[cfg(feature = "embedded")]
    let boot_relay = relay_url.clone();
    #[cfg(not(feature = "embedded"))]
    let boot_relay = relay_url;
    let host = run_on_worker(rt, async move {
        Host::boot_with_relay(&home_buf, boot_relay)
            .await
            .map(Arc::new)
    })?;
    #[cfg(feature = "embedded")]
    {
        replay(rt, home, host, None, relay_url.as_deref())
    }
    #[cfg(not(feature = "embedded"))]
    run_on_worker(rt, async move {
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
    relay_url: Option<String>,
) -> Result<Arc<Host>, String> {
    let home_buf = home.to_path_buf();
    let seed_owned = seed.clone();
    let boot_relay = relay_url.clone();
    let host = run_on_worker(rt, async move {
        Host::boot_with_seed(&home_buf, seed_owned, boot_relay)
            .await
            .map(Arc::new)
    })?;
    replay(rt, home, host, Some(seed), relay_url.as_deref())
}

/// Close the open store, open it again, and replay from the relay. A snapshot
/// installed beside a store is moved in by the next open. Holding the write
/// guard drains all in-flight operations before shutdown and keeps concurrent
/// callers waiting until the new host is installed.
#[cfg(feature = "embedded")]
pub(super) fn run(node: &super::Node) -> Result<(), String> {
    let mut guard = node.write_host();
    let Some(host) = guard.take() else {
        return Err("the node is closed".to_owned());
    };
    let home = node.home().to_path_buf();
    let seed = node.external_seed();
    let relay = node.relay_url().map(str::to_owned);
    let reopened = reopen(node.runtime(), &home, host, seed.as_ref(), relay.as_deref())?;
    let replayed = replay(
        node.runtime(),
        &home,
        reopened,
        seed.as_ref(),
        relay.as_deref(),
    )?;
    *guard = Some(replayed);
    crate::in_process::clear(&home);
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
    relay_url: Option<&str>,
) -> Result<Arc<Host>, String> {
    let mut host = run_on_worker(rt, async move {
        crate::log_sync::catch_up_at_start(&host).await;
        Ok(host)
    })?;
    while crate::snapshot_move::take_waiting() {
        host = reopen(rt, home, host, seed, relay_url)?;
        host = run_on_worker(rt, async move {
            crate::log_sync::catch_up_at_start(&host).await;
            Ok(host)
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
    relay_url: Option<&str>,
) -> Result<Arc<Host>, String> {
    let folders = host.store_folders();
    // A snapshot upload keeps its own handle to this host. The daemon aborts
    // that lane when it stops. Drop it before the store closes, or the close
    // waits on a handle this process still holds. Moving `host` into the
    // worker ensures it is dropped before `run_on_worker` returns.
    run_on_worker(rt, async move {
        crate::log_sync::stop_snapshot_lanes_for_home(&host.home).await;
        host.shutdown_databases().await
    })?;
    if !crate::snapshot_move::released(&folders) {
        return Err("a closed store is still held; the embedded node does not re-exec".into());
    }
    let home_buf = home.to_path_buf();
    let seed_owned = seed.cloned();
    let relay_owned = relay_url.map(str::to_owned);
    run_on_worker(rt, async move {
        match seed_owned {
            Some(seed) => Host::boot_with_seed(&home_buf, seed, relay_owned)
                .await
                .map(Arc::new),
            None => Host::boot_with_relay(&home_buf, relay_owned)
                .await
                .map(Arc::new),
        }
    })
}
