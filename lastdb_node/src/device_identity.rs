//! Stable sync device id under `<home>/log-sync/device-id`.
//!
//! It is random, made once for an installation, and names the stream that the
//! installation signs. The host reads it when it opens the store, because each
//! captured write is stamped with it at its commit, and the sync code reads it
//! for every entry it signs.

use std::path::Path;

use mutation_log::StreamId;
use rand::RngCore;

use crate::profile::private_fs as disk;

const LIMIT: usize = 4096;

/// Fresh random 32-byte device stream id.
pub(crate) fn random_device_id() -> StreamId {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    StreamId::from_bytes(bytes)
}

pub(crate) fn device_id(home: &Path) -> Result<StreamId, String> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    let _guard = LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let path = home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(disk_format::layout::LOG_SYNC_DEVICE_FILE);
    if let Some(bytes) = disk::read_limited(&path, LIMIT).map_err(|_| "cannot read device id")? {
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| "device id is not text")?
            .trim();
        return StreamId::parse(text).map_err(|_| "device id is not 64 lowercase hex".into());
    }
    let fresh = random_device_id();
    disk::write_private(&path, format!("{fresh}\n").as_bytes())
        .map_err(|_| "cannot write device id")?;
    Ok(fresh)
}

/// Replace the installation's stream id with a new random one.
///
/// The signed-log device id is 32 bytes (`Hex32`), not a UUID. A UUIDv4 cannot
/// name a stream. Pairing import calls this so the new device never reuses the
/// source device id: two writers on one `(node_key, device_id)` stream break
/// append-only history and Lamport ordering. The source id is not an input.
pub(crate) fn replace_with_fresh(home: &Path) -> Result<StreamId, String> {
    let fresh = random_device_id();
    replace(home, fresh)?;
    Ok(fresh)
}

/// Name `stream` as the installation's stream id. An open store keeps the id it opened with, so
/// the caller opens every store again.
pub(crate) fn replace(home: &Path, stream: StreamId) -> Result<(), String> {
    let path = home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(disk_format::layout::LOG_SYNC_DEVICE_FILE);
    disk::write_private(&path, format!("{stream}\n").as_bytes())
        .map_err(|_| "cannot write device id".into())
}
