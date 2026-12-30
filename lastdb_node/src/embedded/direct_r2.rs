//! Embedded/FFI entry points for DEV direct-R2 open, sync, and restore.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use zeroize::Zeroizing;

use super::{normalize_relay_url, run_on_worker, runtime, Node};
use crate::host::{lock_home, Host};
use crate::log_sync::direct_r2::{
    mark_restored_home, prepare_embedded, read_origin_for, require_environment,
    restore_dev_owner_from, tick_embedded, validate_read_origin, DevSupervisor,
};
use crate::profile::endpoints::Environment;
use lastdb_cloud_api::scalar::AccountId;

/// Read origin and supervisor owned by one embedded node.
#[derive(Default)]
pub(super) struct DirectState {
    read_origin: Option<String>,
    supervisor: Option<DevSupervisor>,
    /// When this node last tried to move its relay home here ([`super::move_home`]).
    pub(super) move_tried: Option<std::time::Instant>,
}

pub(super) type DirectHandle = Arc<Mutex<DirectState>>;

pub(super) fn empty_handle() -> DirectHandle {
    Arc::default()
}

fn lock_handle(handle: &DirectHandle) -> MutexGuard<'_, DirectState> {
    handle.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(super) fn close(handle: &DirectHandle) {
    *lock_handle(handle) = DirectState::default();
}

/// Drop the drivers of the databases. The next turn connects again.
pub(super) fn disconnect(handle: &DirectHandle) {
    lock_handle(handle).supervisor = None;
}

/// Keep the environment this process already selected; with none, select DEV.
fn select(read_origin: &str) -> Result<String, String> {
    let origin = validate_read_origin(read_origin)?;
    let environment = Environment::from_env_or_pinned().unwrap_or(Environment::Dev);
    if !crate::profile::endpoints::set_home_environment(environment) {
        return Err("direct R2 conflicts with the selected environment".into());
    }
    require_environment()?;
    Ok(origin)
}

/// Open a direct-R2 DEV home with an explicit read origin.
///
/// A fresh enrolled home is marked automatically. Restored and previously
/// marked homes reopen as before. `relay_url` is kept on the node for
/// [`super::Node`] `connect_dev` and is not applied as a host relay override
/// (direct-R2 homes refuse that override).
///
/// # Errors
/// The read origin is invalid, the home cannot enroll for direct R2, or boot fails.
pub fn open_with_relay(
    data_dir: impl AsRef<Path>,
    relay_url: Option<String>,
    read_origin: &str,
) -> Result<Node, String> {
    open_at(data_dir, None, relay_url, read_origin)
}

/// [`open_with_relay`] with a host-held seed.
///
/// # Errors
/// The seed is not 32 bytes, the read origin is invalid, or boot fails.
pub fn open_with_seed(
    data_dir: impl AsRef<Path>,
    relay_url: Option<String>,
    seed: Vec<u8>,
    read_origin: &str,
) -> Result<Node, String> {
    let seed = Zeroizing::new(seed);
    let bytes: [u8; 32] = seed
        .as_slice()
        .try_into()
        .map_err(|_| "the node seed is 32 bytes".to_string())?;
    open_at(
        data_dir,
        Some(&Zeroizing::new(bytes)),
        relay_url,
        read_origin,
    )
}

/// Prepare a normal embedded open. Existing classic homes and other relay
/// environments retain their original transport.
pub(super) fn prepare_automatic(
    home: &Path,
    seed: Option<&Zeroizing<[u8; 32]>>,
    relay_url: Option<&str>,
) -> Result<bool, String> {
    use crate::log_sync::direct_r2::auto;
    use crate::profile::endpoints::Environment;

    let marked = || {
        !matches!(
            home.join(crate::host::R2_MODE).symlink_metadata(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        )
    };
    // A marked home takes its own cloud API, and so does one whose environment offers Direct
    // Sync. DEV is also inferred for a signed DEV-only build.
    let named = super::enrollment::cloud_environment(relay_url);
    match named {
        Some(Environment::Dev) => auto::prepare_embedded_environment(home),
        Some(environment) if marked() || read_origin_for(environment).is_ok() => {
            crate::profile::endpoints::set_home_environment(environment);
        }
        _ if relay_url.is_some() => return Ok(false),
        _ => {}
    }
    let seed = seed.map(|seed| &**seed);
    auto::enable(home, seed)?;
    if !marked() {
        return Ok(false);
    }
    if named.is_some_and(|environment| require_environment() != Ok(environment)) {
        return Err("the relay URL and this home are in different environments".into());
    }
    auto::validate(home, seed)?;
    Ok(true)
}

fn open_at(
    data_dir: impl AsRef<Path>,
    seed: Option<&Zeroizing<[u8; 32]>>,
    relay_url: Option<String>,
    read_origin: &str,
) -> Result<Node, String> {
    let home = data_dir.as_ref();
    if home.as_os_str().is_empty() {
        return Err("data_dir is empty".into());
    }
    let read_origin = select(read_origin)?;
    let relay_url = normalize_relay_url(relay_url)?;
    let lock = lock_home(home)?;
    let bytes = seed.map(|seed| &**seed);
    crate::log_sync::direct_r2::auto::enable(home, bytes)?;
    crate::log_sync::direct_r2::auto::validate(home, bytes)?;
    let rt = runtime()?;
    let host = boot_direct(&rt, home, seed)?;
    let host = super::catch_up::replay(&rt, home, host, seed, None)?;
    if !host.direct_r2 {
        return Err("this home is not enrolled for direct R2 sync".into());
    }
    let node =
        Node::from_direct_parts(rt, home.to_path_buf(), seed.cloned(), relay_url, host, lock);
    lock_handle(&node.direct_handle()).read_origin = Some(read_origin);
    Ok(node)
}

fn boot_direct(
    rt: &tokio::runtime::Runtime,
    home: &Path,
    seed: Option<&Zeroizing<[u8; 32]>>,
) -> Result<Arc<Host>, String> {
    let home_buf = home.to_path_buf();
    if let Some(seed) = seed {
        let seed = seed.clone();
        return run_on_worker(rt, async move {
            Host::boot_with_seed(&home_buf, seed, None)
                .await
                .map(Arc::new)
        });
    }
    run_on_worker(rt, async move {
        Host::boot_with_relay(&home_buf, None).await.map(Arc::new)
    })
}

/// One direct-R2 sync turn. Prepares the supervisor on first use after connect.
pub(super) fn sync_tick(node: &Node) -> Result<Vec<String>, String> {
    let host = node.with_host(|host| {
        if !host.direct_r2 {
            return Err("this home is not enrolled for direct R2 sync".into());
        }
        Ok(Arc::clone(host))
    })?;
    if !crate::cloud::sync_enabled(&host.home) {
        return Ok(Vec::new());
    }
    let direct = node.direct_handle();
    run_on_worker(node.runtime(), async move {
        if !crate::cloud::sync_enabled(&host.home) {
            return Ok(Vec::new());
        }
        if crate::log_sync::direct_r2::auto::unenrolled(&host.home) {
            crate::log_sync::direct_r2::auto::public_turn(&host).await;
            return Ok(Vec::new());
        }
        let (existing, read_origin) = {
            let mut state = lock_handle(&direct);
            (state.supervisor.take(), state.read_origin.clone())
        };
        let mut supervisor = match existing {
            Some(supervisor) => supervisor,
            None => match prepare_embedded(&host, read_origin.as_deref())? {
                Some(supervisor) => supervisor,
                None => return Ok(Vec::new()),
            },
        };
        let ran = tick_embedded(&host, &mut supervisor).await;
        lock_handle(&direct).supervisor = Some(supervisor);
        ran
    })
}

/// Restore every owned DEV database into a fresh home through direct R2.
///
/// # Errors
/// The phrase, destination, or read origin is invalid, or restore fails.
pub fn restore_from_recovery_phrase(
    phrase: String,
    destination: &Path,
    read_origin: &str,
) -> Result<(), String> {
    let phrase = Zeroizing::new(phrase);
    if destination.as_os_str().is_empty() {
        return Err("destination is empty".into());
    }
    let read_origin = select(read_origin)?;
    let seed = Zeroizing::new(crate::cloud::seed_from_phrase(&phrase)?);
    drop(phrase);
    let account = account_from_seed(&seed)?;
    let staged = super::restore::stage_with_identity(destination, &seed)?;
    let staged_path = staged.path().to_path_buf();
    let rt = runtime()?;
    run_on_worker(&rt, async move {
        let _lock = crate::host::lock_home(&staged_path)?;
        restore_dev_owner_from(&staged_path, &seed, account, &read_origin).await?;
        mark_restored_home(&staged_path)?;
        Ok(())
    })?;
    staged.publish(destination)
}

fn account_from_seed(seed: &Zeroizing<[u8; 32]>) -> Result<AccountId, String> {
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed.as_ref())
        .map_err(|error| format!("identity key is not a valid Ed25519 seed: {error}"))?;
    let hash = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    AccountId::try_from(hash).map_err(|_| "invalid node account".into())
}
