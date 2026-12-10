//! Open a pairing object, confirm the node, then install a fresh device id.

use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::io::AsRawFd as _;
use std::path::Path;

use encrypted_mailbox::ObjectAddress;
use serde::Serialize;
use zeroize::Zeroizing;

use disk_format::dto_home::{DatabaseRegistryFile, RegistryReadKeyFile};

use super::bundle::{open_sealed, Bundle};
use super::code::{self, Session};
use super::{require_enabled, transfer};

#[derive(Serialize)]
pub struct Preview {
    pub name: String,
    pub fingerprint: String,
    pub account: String,
    pub node_key: String,
    pub databases: usize,
    pub database_names: Vec<String>,
}

/// A commit that leaves the node seed with the caller.
///
/// The CLI writes `identity.key`. The phone does not: the host stores these
/// 32 bytes (on iOS, the Keychain, ThisDeviceOnly) and passes them back when
/// it opens the node. `Debug` is not derived, so the seed is not printed.
pub struct HostCommit {
    pub name: String,
    pub fingerprint: String,
    pub device_id: String,
    pub database_names: Vec<String>,
    pub seed: Zeroizing<[u8; 32]>,
    /// When this device must stop using the identity, in Unix ms. The host
    /// stores it with the seed and opens with `Node::open_paired`, which
    /// refuses and wipes the home once this time has passed.
    pub device_expires_ms: Option<u64>,
    /// Set when the identity is installed but the one-time key or the mailbox
    /// object could not be deleted. The host still has to store `seed`.
    pub mailbox_cleanup: Option<String>,
}

#[derive(Serialize)]
pub struct CommitReport {
    pub name: String,
    pub fingerprint: String,
    pub account: String,
    pub node_key: String,
    pub device_id: String,
    pub databases: usize,
}

struct Opened {
    bundle: Bundle,
    address: ObjectAddress,
    recipient: [u8; 32],
    exp_ms: u64,
}

pub async fn preview(home: &Path, payload: &str) -> Result<Preview, String> {
    require_enabled()?;
    let opened = open_for(home, payload).await?;
    Ok(view(&opened.bundle))
}

/// Preview when the sealed object is already in the mailbox.
///
/// `Ok(None)` means the object is not there yet. The one-time key stays, and
/// nothing is written. Any other failure is returned.
pub async fn poll(home: &Path, payload: &str) -> Result<Option<Preview>, String> {
    match preview(home, payload).await {
        Ok(view) => Ok(Some(view)),
        Err(error) if error == super::NOT_IN_MAILBOX => Ok(None),
        Err(error) => Err(error),
    }
}

pub async fn commit(home: &Path, payload: &str, confirm: &str) -> Result<CommitReport, String> {
    let installed = finish(home, payload, confirm, SeedPlace::File).await?;
    Ok(installed.report)
}

/// Commit and return the seed instead of writing `identity.key`.
///
/// A mailbox or session cleanup failure is `mailbox_cleanup`. The seed is
/// still returned: this path has not written `identity.key`, and the one-time
/// key may already be gone, so the host cannot retry the same import.
pub async fn commit_for_host(
    home: &Path,
    payload: &str,
    confirm: &str,
) -> Result<HostCommit, String> {
    let installed = finish(home, payload, confirm, SeedPlace::Host).await?;
    Ok(HostCommit {
        name: installed.report.name,
        fingerprint: installed.report.fingerprint,
        device_id: installed.report.device_id,
        database_names: installed.database_names,
        seed: installed.seed,
        device_expires_ms: installed.device_expires_ms,
        mailbox_cleanup: installed.mailbox_cleanup,
    })
}

/// Delete the one-time key, and the mailbox object when the mailbox answers.
///
/// A session that is already gone is finished. After this returns, the payload
/// cannot be opened: the key that would open it is gone.
pub async fn cancel(home: &Path) -> Result<(), String> {
    require_enabled()?;
    let Some(session) = code::current(home)? else {
        return Ok(());
    };
    code::delete_session(home)?;
    transfer::delete(home, &session.address)
        .await
        .map_err(|error| {
            format!(
                "pairing cancelled the one-time key but the mailbox object was not deleted: {error}"
            )
        })
}

async fn finish(
    home: &Path,
    payload: &str,
    confirm: &str,
    place: SeedPlace,
) -> Result<Installed, String> {
    require_enabled()?;
    let opened = open_for(home, payload).await?;
    if opened.bundle.fingerprint() != confirm.trim() {
        return Err("pairing confirmation does not match this node's fingerprint".into());
    }
    let _stopped = lock_stopped(home)?;
    let session = code::load_session(home)?;
    require_same_session(&session, opened.address, opened.recipient, opened.exp_ms)?;
    let mut installed = install(home, opened.bundle, place)?;
    let session_deleted = code::delete_session(home);
    let mailbox_deleted = transfer::delete(home, &opened.address).await;
    if matches!(place, SeedPlace::File) {
        session_deleted?;
        mailbox_deleted.map_err(|error| {
            format!(
                "pairing committed the identity but the mailbox object was not deleted: {error}"
            )
        })?;
        return Ok(installed);
    }
    installed.mailbox_cleanup = host_cleanup(session_deleted, mailbox_deleted);
    Ok(installed)
}

/// The host path has no `identity.key` to fall back on. Cleanup notes travel
/// with the seed. The CLI path still returns those failures as errors.
fn host_cleanup(
    session_deleted: Result<(), String>,
    mailbox_deleted: Result<(), String>,
) -> Option<String> {
    let mut notes = Vec::new();
    if let Err(error) = session_deleted {
        notes.push(format!("the one-time key was not deleted: {error}"));
    }
    if let Err(error) = mailbox_deleted {
        notes.push(format!(
            "pairing committed the identity but the mailbox object was not deleted: {error}"
        ));
    }
    if notes.is_empty() {
        None
    } else {
        Some(notes.join("; "))
    }
}

async fn open_for(home: &Path, payload: &str) -> Result<Opened, String> {
    let (address, recipient, exp_ms) = code::parse_payload(payload)?;
    let session = code::load_session(home)?;
    require_same_session(&session, address, recipient, exp_ms)?;
    let object = transfer::fetch(home, &address).await?;
    let bundle = open_sealed(&object, &session.secret, address, recipient, exp_ms)?;
    Ok(Opened {
        bundle,
        address,
        recipient,
        exp_ms,
    })
}

fn require_same_session(
    session: &Session,
    address: ObjectAddress,
    recipient: [u8; 32],
    exp_ms: u64,
) -> Result<(), String> {
    if session.address == address && session.public_key == recipient && session.exp_ms == exp_ms {
        Ok(())
    } else {
        Err("pairing code is not valid".into())
    }
}

fn view(bundle: &Bundle) -> Preview {
    Preview {
        name: bundle.name().to_owned(),
        fingerprint: bundle.fingerprint().to_owned(),
        account: bundle.account().to_owned(),
        node_key: bundle.node_key().to_owned(),
        databases: bundle.database_count(),
        database_names: bundle.database_names(),
    }
}

#[derive(Clone, Copy)]
enum SeedPlace {
    File,
    Host,
}

struct Installed {
    report: CommitReport,
    database_names: Vec<String>,
    seed: Zeroizing<[u8; 32]>,
    device_expires_ms: Option<u64>,
    mailbox_cleanup: Option<String>,
}

fn install(home: &Path, bundle: Bundle, place: SeedPlace) -> Result<Installed, String> {
    crate::host::owned::refuse_populated(home)?;
    if matches!(place, SeedPlace::Host)
        && crate::offline_home::read_home_identity_seed(home)?.is_some()
    {
        return Err("the host stores the pairing seed; this home already has identity.key".into());
    }
    let device_expires_ms = bundle.device_expires_ms();
    if let Some(expires) = device_expires_ms {
        // A time-limited pairing is only for a host that enforces the end:
        // the embedded node opens it with `open_paired`. `identity.key` has
        // no end time, so the file path refuses it.
        if matches!(place, SeedPlace::File) {
            return Err("this pairing code is time-limited; pair it from the phone app".into());
        }
        if super::code::now_ms()? >= expires {
            return Err(super::EXPIRED.into());
        }
    }
    let seed = bundle.seed_bytes()?;
    let shown = view(&bundle);
    let registry = bundle.into_registry();
    crate::host::owned::validate_pairing_registry(&seed, &registry)?;
    let previous_registry = snapshot_registry(home)?;
    let new_stores = derived_ids(&registry);
    crate::pairing_stores::record(home, &new_stores)?;
    let device = crate::device_identity::replace_with_fresh(home)?;
    crate::host::owned::install_pairing_registry(home, &seed, registry)?;
    if let Err(error) = place_seed(home, &seed, place) {
        let seed_replaced = crate::offline_home::read_home_identity_seed(home)
            .ok()
            .flatten()
            .is_some_and(|on_disk| on_disk.as_slice() == seed.as_slice());
        if !seed_replaced {
            restore_registry(home, previous_registry.as_deref());
        }
        return Err(error);
    }
    Ok(Installed {
        report: CommitReport {
            name: shown.name,
            fingerprint: shown.fingerprint,
            account: shown.account,
            node_key: shown.node_key,
            device_id: device.to_hex(),
            databases: shown.databases,
        },
        database_names: shown.database_names,
        seed,
        device_expires_ms,
        mailbox_cleanup: None,
    })
}

fn snapshot_registry(home: &Path) -> Result<Option<Vec<u8>>, String> {
    let path = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(disk_format::layout::REGISTRY_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("cannot read databases/registry.json: {error}")),
    }
}

fn restore_registry(home: &Path, previous: Option<&[u8]>) {
    let path = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(disk_format::layout::REGISTRY_FILE);
    match previous {
        Some(bytes) => {
            let _ = crate::profile::private_fs::write_private(&path, bytes);
        }
        None => {
            let _ = crate::profile::private_fs::remove_private(&path);
        }
    }
}

fn place_seed(home: &Path, seed: &[u8; 32], place: SeedPlace) -> Result<(), String> {
    match place {
        SeedPlace::File => write_seed(home, seed),
        SeedPlace::Host => Ok(()),
    }
}

fn derived_ids(registry: &DatabaseRegistryFile) -> Vec<String> {
    registry
        .databases
        .iter()
        .filter(|row| {
            row.id != registry.default_id && matches!(row.read_key, RegistryReadKeyFile::Derived)
        })
        .map(|row| row.id.clone())
        .collect()
}

fn write_seed(home: &Path, seed: &[u8; 32]) -> Result<(), String> {
    let bytes = Zeroizing::new(seed.to_vec());
    crate::profile::private_fs::write_private(
        &home.join(disk_format::layout::IDENTITY_KEY_FILE),
        &bytes,
    )
    .map_err(|error| format!("cannot write identity.key: {error}"))
}

struct StoppedHome {
    _file: std::fs::File,
}

fn lock_stopped(home: &Path) -> Result<StoppedHome, String> {
    let path = home.join(disk_format::layout::HOME_LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .mode(disk_format::layout::PRIVATE_FILE_MODE)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .map_err(|error| format!("cannot open the home lock: {error}"))?;
    // SAFETY: `file` owns a live descriptor for the duration of this flock call.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Err("stop lastdbd before committing a paired identity".into());
        }
        return Err(format!("cannot lock the home: {error}"));
    }
    Ok(StoppedHome { _file: file })
}
