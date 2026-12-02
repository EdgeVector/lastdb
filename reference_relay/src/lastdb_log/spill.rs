//! Large signed envelopes live beside the relay's blobs. A log row names the digest
//! only after the bytes and directory entry are durable.

use std::path::Path;

use app_identity_crypto::hex_lower;
use sha2::{Digest, Sha256};
use tokio::{fs, io::AsyncWriteExt};

use super::storage_error;
use crate::{error::ApiResult, store::is_hex64};

pub(super) async fn persist(root: &Path, bytes: &[u8]) -> ApiResult<String> {
    let digest = digest(bytes);
    let temporary = root.join("write.tmp");
    let mut file = fs::File::create(&temporary)
        .await
        .map_err(|_| storage_error())?;
    file.write_all(bytes).await.map_err(|_| storage_error())?;
    file.sync_all().await.map_err(|_| storage_error())?;
    fs::rename(&temporary, root.join(&digest))
        .await
        .map_err(|_| storage_error())?;
    fs::File::open(root)
        .await
        .map_err(|_| storage_error())?
        .sync_all()
        .await
        .map_err(|_| storage_error())?;
    Ok(digest)
}

pub(super) async fn read(root: &Path, digest: &str) -> ApiResult<Vec<u8>> {
    if !is_hex64(digest) {
        return Err(storage_error());
    }
    let bytes = fs::read(root.join(digest))
        .await
        .map_err(|_| storage_error())?;
    if self::digest(&bytes) != digest {
        return Err(storage_error());
    }
    Ok(bytes)
}

pub(super) fn digest(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

pub(super) async fn remove(root: &Path, digest: &str) {
    if let Err(error) = fs::remove_file(root.join(digest)).await {
        eprintln!("reference_relay: cannot remove a trimmed large log item: {error}");
    }
}
