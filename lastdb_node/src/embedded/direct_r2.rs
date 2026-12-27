//! Embedded/FFI entry points for DEV direct-R2 open, sync, and restore.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use zeroize::Zeroizing;

use super::{normalize_relay_url, run_on_worker, runtime, Node};
use crate::host::{lock_home, Host};
use crate::log_sync::direct_r2::{
    clear_embedded_read_origin, install_embedded_read_origin, mark_restored_home, prepare_embedded,
    require_dev_build, restore_dev_owner, tick_embedded, DevSupervisor,
};
use crate::profile::endpoints::Environment;
use lastdb_cloud_api::scalar::AccountId;

/// Optional supervisor held between embedded sync turns.
pub(super) type DirectHandle = Arc<Mutex<Option<DevSupervisor>>>;

pub(super) fn empty_handle() -> DirectHandle {
    Arc::new(Mutex::new(None))
}

fn lock_handle(handle: &DirectHandle) -> MutexGuard<'_, Option<DevSupervisor>> {
    handle.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Open a marked direct-R2 home with an explicit DEV read origin.
///
/// `relay_url` is kept on the node for [`super::Node`] `connect_dev` and is not
/// applied as a host relay override (direct-R2 homes refuse that override).
///
/// # Errors
/// The read origin is invalid, the home is not a direct-R2 home, or boot fails.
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
    install_embedded_read_origin(read_origin)?;
    if !crate::profile::endpoints::set_home_environment(Environment::Dev) {
        clear_embedded_read_origin();
        return Err("direct R2 conflicts with the selected environment".into());
    }
    if let Err(error) = require_dev_build() {
        clear_embedded_read_origin();
        return Err(error);
    }
    let relay_url = match normalize_relay_url(relay_url) {
        Ok(url) => url,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    if matches!(
        home.join(crate::host::R2_MODE).symlink_metadata(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ) {
        clear_embedded_read_origin();
        return Err("open a restored or marked direct R2 home".into());
    }
    let lock = match lock_home(home) {
        Ok(lock) => lock,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    let rt = match runtime() {
        Ok(rt) => rt,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    let host = match boot_direct(&rt, home, seed) {
        Ok(host) => host,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    if !host.direct_r2 {
        clear_embedded_read_origin();
        return Err("this home is not enrolled for direct R2 sync".into());
    }
    Ok(Node::from_direct_parts(
        rt,
        home.to_path_buf(),
        seed.cloned(),
        relay_url,
        host,
        lock,
    ))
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
    let direct = node.direct_handle();
    run_on_worker(node.runtime(), async move {
        let existing = lock_handle(&direct).take();
        let mut supervisor = match existing {
            Some(supervisor) => supervisor,
            None => prepare_embedded(&host).await?,
        };
        let ran = tick_embedded(&host, &mut supervisor).await;
        *lock_handle(&direct) = Some(supervisor);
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
    install_embedded_read_origin(read_origin)?;
    if !crate::profile::endpoints::set_home_environment(Environment::Dev) {
        clear_embedded_read_origin();
        return Err("direct R2 conflicts with the selected environment".into());
    }
    if let Err(error) = require_dev_build() {
        clear_embedded_read_origin();
        return Err(error);
    }
    let seed = match crate::cloud::seed_from_phrase(&phrase) {
        Ok(seed) => Zeroizing::new(seed),
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    drop(phrase);
    let account = match account_from_seed(&seed) {
        Ok(account) => account,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    let staged = match super::restore::stage_with_identity(destination, &seed) {
        Ok(staged) => staged,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    let staged_path = staged.path().to_path_buf();
    let rt = match runtime() {
        Ok(rt) => rt,
        Err(error) => {
            clear_embedded_read_origin();
            return Err(error);
        }
    };
    let result = run_on_worker(&rt, async move {
        let _lock = crate::host::lock_home(&staged_path)?;
        restore_dev_owner(&staged_path, &seed, account).await?;
        mark_restored_home(&staged_path)?;
        Ok(())
    });
    clear_embedded_read_origin();
    result?;
    staged.publish(destination)
}

fn account_from_seed(seed: &Zeroizing<[u8; 32]>) -> Result<AccountId, String> {
    let pair = fold_db::security::Ed25519KeyPair::from_secret_key(seed.as_ref())
        .map_err(|error| format!("identity key is not a valid Ed25519 seed: {error}"))?;
    let hash = crate::profile::user_hash_from_pubkey(&pair.public_key_base64())?;
    AccountId::try_from(hash).map_err(|_| "invalid node account".into())
}
