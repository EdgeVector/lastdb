//! File bytes of a record, as they enter and leave a sealed blob.
//!
//! Personal multi-device sync and shared-database sync use this same path.
//! The sealed envelope, the relay blob id, and the open-and-apply steps are
//! identical; only the database read key that seals the bytes differs.

use std::path::{Path, PathBuf};

use fold_db::record_value::FileMarker;
use sha2::{Digest, Sha256};

/// A sealed blob is the plaintext inside the envelope: version byte, nonce (12)
/// and tag (16). The size the relay reports for a blob is the file size plus this.
pub(crate) const ENVELOPE_OVERHEAD: u64 = 29;

/// The SHA-256 of `bytes`, as 64 lowercase hex characters.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(bytes))
}

/// True when `bytes` are the file the marker describes.
pub(crate) fn is_file_of(bytes: &[u8], marker: &FileMarker) -> bool {
    marker.size_bytes == bytes.len() as u64 && sha256_hex(bytes) == marker.sha256
}

/// Path of a staged sealed blob for this database.
pub(crate) fn staged_path(home: &Path, database_id: &str, sha256: &str) -> PathBuf {
    home.join("log-sync")
        .join(database_id)
        .join("blobs")
        .join(sha256)
}

/// Destination path for a blob fetched for materialize or personal apply.
pub(crate) fn incoming_path(home: &Path, database_id: &str, sha256: &str) -> PathBuf {
    home.join("log-sync")
        .join(database_id)
        .join("incoming")
        .join(sha256)
}

/// Fetch a sealed blob from the relay into `log-sync/<id>/incoming/<sha>`.
pub(crate) async fn fetch_incoming(
    client: &crate::log_sync::relay::RelayClient,
    home: &Path,
    database_id: &str,
    sha256: &str,
    sealed_bytes: u64,
) -> Result<PathBuf, String> {
    let dest = incoming_path(home, database_id, sha256);
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("cannot create incoming blob dir: {error}"))?;
    }
    client
        .blob_get(database_id, sha256, sealed_bytes, &dest)
        .await?;
    Ok(dest)
}

/// Remove staged sealed blobs that uploaded entries named.
pub(crate) fn gc_staged(home: &Path, database_id: &str, sha256s: &[String]) {
    for sha256 in sha256s {
        let path = staged_path(home, database_id, sha256);
        let _ = std::fs::remove_file(path);
    }
}
