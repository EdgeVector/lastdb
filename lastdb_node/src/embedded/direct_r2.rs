//! Embedded/FFI entry points for DEV direct-R2 open, sync, and restore.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use zeroize::Zeroizing;

use super::{normalize_relay_url, Node};
use crate::host::lock_home;
use crate::log_sync::direct_r2::{
    auto, mark_restored_home, prepare_embedded, require_environment, restore_dev_owner_from,
    sync_embedded, validate_read_origin, DevSupervisor,
};
use crate::log_sync::sync_report::Ended;
use crate::profile::endpoints::Environment;
use crate::worker::{run_on_worker, runtime};
use lastdb_cloud_api::scalar::AccountId;

/// Read origin and supervisor owned by one embedded node.
#[derive(Default)]
pub(super) struct DirectState {
    read_origin: Option<String>,
    supervisor: Option<DevSupervisor>,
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
/// [`super::Node`] `connect_dev`.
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

/// Select what `relay_url` names for this process: a LastDB Cloud environment, or the relay on
/// this machine. DEV is also inferred for a signed DEV-only build.
///
/// # Errors
/// The URL names neither, or this process already uses another one.
pub(super) fn select_relay(home: &Path, relay_url: Option<&str>) -> Result<(), String> {
    let Some(url) = relay_url else {
        return Ok(());
    };
    if crate::cloud::is_loopback_http_url(url) {
        return crate::cloud::open_with_local_relay(url);
    }
    let environment = super::enrollment::cloud_environment(Some(url))
        .ok_or("the relay URL is not a LastDB Cloud API or a relay on this machine")?;
    if environment == Environment::Dev {
        auto::prepare_embedded_environment(home);
    } else {
        crate::profile::endpoints::set_home_environment(environment);
    }
    if require_environment() != Ok(environment) {
        return Err("the relay URL and this home are in different environments".into());
    }
    Ok(())
}

/// Mark the home for Direct Sync, or check its mark, before its first database opens.
pub(super) fn prepare(
    home: &Path,
    seed: Option<&Zeroizing<[u8; 32]>>,
    relay_url: Option<&str>,
) -> Result<(), String> {
    select_relay(home, relay_url)?;
    let seed = seed.map(|seed| &**seed);
    auto::enable(home, seed)?;
    auto::validate(home, seed)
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
    let relay_url = normalize_relay_url(relay_url)?;
    // A relay on this machine is the admission address and the object store. Register it
    // before the environment check so sync can run without cloud credentials, the same way
    // [`super::Node::open_with_relay`] does for a loopback URL.
    if let Some(url) = relay_url
        .as_deref()
        .filter(|url| crate::cloud::is_loopback_http_url(url))
    {
        crate::cloud::open_with_local_relay(url)?;
    }
    let read_origin = select(read_origin)?;
    let lock = lock_home(home)?;
    let bytes = seed.map(|seed| &**seed);
    auto::enable(home, bytes)?;
    auto::validate(home, bytes)?;
    let rt = runtime()?;
    let host = super::boot(&rt, home, seed)?;
    let node = Node::from_direct_parts(rt, home.to_path_buf(), relay_url, host, lock);
    lock_handle(&node.direct_handle()).read_origin = Some(read_origin);
    Ok(node)
}

/// One Direct Sync round, going on until `until`. Prepares the supervisor on first use after
/// connect.
pub(super) fn sync(node: &Node, until: Instant) -> Result<BTreeMap<String, Ended>, String> {
    let host = node.with_host(|host| Ok(Arc::clone(host)))?;
    let direct = node.direct_handle();
    run_on_worker(node.runtime(), async move {
        if !crate::cloud::sync_enabled(&host.home) {
            return Ok(BTreeMap::new());
        }
        if auto::unenrolled(&host.home) {
            let turns = auto::public_turn(&host, until).await.into_iter();
            return Ok(turns
                .map(|(id, turn)| {
                    let ended = turn.map_or_else(
                        |error| Ended::failed(&error),
                        |step| Ended::clean(step.more, step.moved),
                    );
                    (id, ended)
                })
                .collect());
        }
        let (existing, read_origin) = {
            let mut state = lock_handle(&direct);
            (state.supervisor.take(), state.read_origin.clone())
        };
        let mut supervisor = match existing {
            Some(supervisor) => supervisor,
            None => match prepare_embedded(&host, read_origin.as_deref())? {
                Some(supervisor) => supervisor,
                None => return Ok(BTreeMap::new()),
            },
        };
        let ended = sync_embedded(&host, &mut supervisor, until).await;
        lock_handle(&direct).supervisor = Some(supervisor);
        ended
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
    restore_owned(&seed, destination, read_origin, &[])
}

/// Restore every database that the owner of `seed` published, and check that `wanted` is among
/// them.
pub(super) fn restore_owned(
    seed: &Zeroizing<[u8; 32]>,
    destination: &Path,
    read_origin: String,
    wanted: &[String],
) -> Result<(), String> {
    let account = account_from_seed(seed)?;
    let staged = super::restore::stage_with_identity(destination, seed)?;
    let staged_path = staged.path().to_path_buf();
    let (seed, wanted) = (seed.clone(), wanted.to_vec());
    let rt = runtime()?;
    run_on_worker(&rt, async move {
        let _lock = crate::host::lock_home(&staged_path)?;
        let (_, restored) =
            restore_dev_owner_from(&staged_path, &seed, account, &read_origin).await?;
        for id in &wanted {
            if !restored.iter().any(|row| &row.database == id) {
                return Err(format!("the owner published no database {id}"));
            }
        }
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
