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
}

pub async fn preview(home: &Path, payload: &str) -> Result<Preview, String> {
    require_enabled()?;
    let opened = open_for(home, payload).await?;
    Ok(view(&opened.bundle))
}

pub async fn commit(home: &Path, payload: &str, confirm: &str) -> Result<CommitReport, String> {
    require_enabled()?;
    let opened = open_for(home, payload).await?;
    if opened.bundle.fingerprint() != confirm.trim() {
        return Err("pairing confirmation does not match this node's fingerprint".into());
    }
    let _stopped = lock_stopped(home)?;
    let report = install(home, opened.bundle)?;
    let session_deleted = code::delete_session(home);
    let mailbox_deleted = transfer::delete(home, &opened.address).await;
    session_deleted?;
    mailbox_deleted.map_err(|error| {
        format!("pairing committed the identity but the mailbox object was not deleted: {error}")
    })?;
    Ok(report)
}

async fn open_for(home: &Path, payload: &str) -> Result<Opened, String> {
    let (address, recipient, exp_ms) = code::parse_payload(payload)?;
    let session = code::load_session(home)?;
    require_same_session(&session, address, recipient, exp_ms)?;
    let object = transfer::fetch(home, &address).await?;
    let bundle = open_sealed(&object, &*session.secret, address, recipient, exp_ms)?;
    Ok(Opened { bundle, address })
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
    }
}

fn install(home: &Path, bundle: Bundle) -> Result<CommitReport, String> {
    crate::host::owned::refuse_populated(home)?;
    let seed = bundle.seed_bytes()?;
    let report = view(&bundle);
    let registry = bundle.into_registry();
    let new_stores = derived_ids(&registry);
    write_seed(home, &*seed)?;
    crate::host::owned::install_pairing_registry(home, &*seed, registry)?;
    crate::pairing_stores::record(home, &new_stores)?;
    let device = crate::device_identity::replace_with_fresh(home)?;
    Ok(CommitReport {
        name: report.name,
        fingerprint: report.fingerprint,
        account: report.account,
        node_key: report.node_key,
        device_id: device.to_hex(),
        databases: report.databases,
    })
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
