//! Phone-side pairing. Every call goes through `lastdb_node::pairing`.
//!
//! The node seed is returned to the host. This crate does not write
//! `identity.key`. On iOS the host stores those 32 bytes in the Keychain with
//! `kSecAttrAccessibleWhenUnlockedThisDeviceOnly` and passes them to
//! [`super::Node::open_with_seed`] on the next open. A callback would have to
//! run while commit holds the home lock, and the next launch would need a
//! second callback to load the seed. Returning `Data` is one value the host
//! already has to keep.

use std::path::Path;

use crate::FfiError;

/// What the phone shows before it commits. No seed.
#[derive(uniffi::Record)]
pub struct PairingPreview {
    pub fingerprint: String,
    pub name: String,
    pub database_names: Vec<String>,
}

/// The committed identity. `seed` is 32 bytes for the host to store.
///
/// `mailbox_cleanup` is set when that seed is installed but the one-time key
/// or the mailbox object could not be deleted. Store the seed anyway. The
/// object cannot be opened once the one-time key is gone.
#[derive(uniffi::Record)]
pub struct PairingImported {
    pub fingerprint: String,
    pub device_id: String,
    pub database_names: Vec<String>,
    pub seed: Vec<u8>,
    /// When this phone must stop using the identity, in Unix ms. Set for a
    /// code the node showed (`lastdb pair qr`). Store it with the seed and
    /// open with [`super::Node::open_paired`].
    pub expires_ms: Option<u64>,
    pub mailbox_cleanup: Option<String>,
}

/// What a scan of the node's QR code gives the phone.
///
/// `payload` is this phone's session code for [`pairing_poll`] and
/// [`pairing_commit`]. `fingerprint` is the node the QR code names: pass it
/// to commit, which refuses a bundle from any other node.
#[derive(uniffi::Record)]
pub struct PairingScan {
    pub payload: String,
    pub fingerprint: String,
}

/// Keep the secret from a QR code that `lastdb pair qr` showed.
///
/// The secret goes only into this home's private pairing session, which
/// commit and cancel delete. Requires `LASTDB_PAIRING=1`.
///
/// # Errors
///
/// Pairing is off, or the QR code is not valid or has expired.
#[uniffi::export]
pub fn pairing_scan(data_dir: &str, qr: &str) -> Result<PairingScan, FfiError> {
    let home = home(data_dir)?;
    let scanned = lastdb_node::pairing::qr::scan(home, qr).map_err(FfiError::node)?;
    Ok(PairingScan {
        payload: scanned.payload,
        fingerprint: scanned.fingerprint,
    })
}

/// Start a pairing session and return the QR payload.
///
/// The payload is a one-time public key, a mailbox address, and a 10-minute
/// expiry. It holds no node secret. Requires `LASTDB_PAIRING=1`.
///
/// # Errors
///
/// Pairing is off, or the session could not be written.
#[uniffi::export]
pub fn pairing_start(data_dir: &str) -> Result<String, FfiError> {
    let home = home(data_dir)?;
    lastdb_node::pairing::show_code(home).map_err(FfiError::node)
}

/// Fetch the sealed object and return its preview, without committing.
///
/// `None` means the Mac has not exported yet. The one-time key stays.
///
/// # Errors
///
/// Pairing is off, the code expired, or the object is not this session's.
#[uniffi::export]
pub fn pairing_poll(data_dir: &str, payload: &str) -> Result<Option<PairingPreview>, FfiError> {
    let home = home(data_dir)?;
    let found = block_on(lastdb_node::pairing::poll(home, payload))?;
    Ok(found.map(preview_from))
}

/// Commit the import. Returns the seed and does not write `identity.key`.
///
/// `fingerprint` is the value [`pairing_poll`] returned. The one-time key and
/// the mailbox object are deleted. When that cleanup fails, the seed is still
/// returned and `mailbox_cleanup` says what remained.
///
/// # Errors
///
/// The fingerprint does not match, the home already has a seed file, or the
/// home is not free to take the identity.
#[uniffi::export]
pub fn pairing_commit(
    data_dir: &str,
    payload: &str,
    fingerprint: &str,
) -> Result<PairingImported, FfiError> {
    let home = home(data_dir)?;
    let committed = block_on(lastdb_node::pairing::commit_for_host(
        home,
        payload,
        fingerprint,
    ))?;
    Ok(PairingImported {
        fingerprint: committed.fingerprint,
        device_id: committed.device_id,
        database_names: committed.database_names,
        seed: committed.seed.to_vec(),
        expires_ms: committed.device_expires_ms,
        mailbox_cleanup: committed.mailbox_cleanup,
    })
}

/// Delete the one-time key. A later poll of this session cannot open the object.
///
/// # Errors
///
/// Pairing is off, or the mailbox object could not be deleted after the key was.
#[uniffi::export]
pub fn pairing_cancel(data_dir: &str) -> Result<(), FfiError> {
    let home = home(data_dir)?;
    block_on(lastdb_node::pairing::cancel(home))
}

fn preview_from(preview: lastdb_node::pairing::Preview) -> PairingPreview {
    PairingPreview {
        fingerprint: preview.fingerprint,
        name: preview.name,
        database_names: preview.database_names,
    }
}

pub(crate) fn now_ms() -> Result<u64, FfiError> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| FfiError::node("system clock is before the unix epoch"))?;
    u64::try_from(elapsed.as_millis()).map_err(|_| FfiError::node("system clock is out of range"))
}

/// Delete a paired home whose time is over. See [`lastdb_node::pairing::qr::wipe_ended`].
pub(crate) fn wipe_paired_home(data_dir: &str) -> Result<(), FfiError> {
    lastdb_node::pairing::qr::wipe_ended(home(data_dir)?).map_err(FfiError::node)
}

fn home(data_dir: &str) -> Result<&Path, FfiError> {
    if data_dir.is_empty() {
        Err(FfiError::node("data_dir is empty"))
    } else {
        Ok(Path::new(data_dir))
    }
}

fn block_on<T>(
    future: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, FfiError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| FfiError::node(format!("pairing runtime: {error}")))?;
    runtime.block_on(future).map_err(FfiError::node)
}
