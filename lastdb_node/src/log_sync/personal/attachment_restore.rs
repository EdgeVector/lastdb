//! Rebuild the staged file store from the sealed blobs bound to the signed snapshot.

use std::path::Path;

use fold_db::storage::disk_pack::snapshot::FileStoreBuilder;
use zeroize::Zeroizing;

use super::attachment_index::{self, MAX_BYTES};
use super::snapshot_manifest::Manifest;
use crate::log_sync::relay::RelayClient;

/// Rebuild one file at a time. A failed download or write aborts the entire staged
/// snapshot. Nothing is opened for use until the final store has been synced.
pub(super) async fn restore(
    client: &RelayClient,
    db: &str,
    key: &[u8; 32],
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    let rows = attachment_index::read(client, db, key, list).await?;
    // One object may serve multiple records. The new local store must fit
    // every row even though the signed list counts each object only once.
    let needed = rows
        .iter()
        .try_fold(0u64, |n, r| n.checked_add(r.source.bytes))
        .ok_or("attachment size overflow")?;
    if let Ok(fs) = rustix::fs::statvfs(data) {
        if fs.f_bavail.saturating_mul(fs.f_frsize) < needed {
            return Err("not enough space to reconstruct the snapshot attachments".into());
        }
    }
    let destination = data.to_path_buf();
    let store_key = Zeroizing::new(*key);
    let mut builder = blocking(move || FileStoreBuilder::new(&destination, &store_key)).await?;
    for row in rows {
        let source = &row.source;
        if source.bytes == 0 || source.bytes > MAX_BYTES {
            return Err("a snapshot file has an invalid sealed length".into());
        }
        // blob_get_bytes verifies the exact length and SHA-256 of the downloaded
        // object. open_row checks that it reconstructs the expected local row.
        let bytes = client
            .blob_get_bytes(db, &source.blob_id, source.bytes)
            .await?;
        let database_id = db.to_owned();
        let row_key = Zeroizing::new(*key);
        builder = blocking(move || {
            let sealed = attachment_index::open_row(&database_id, &row_key, &row, &bytes)?;
            drop(bytes);
            builder.put(&row.path, &sealed)?;
            Ok(builder)
        })
        .await?;
    }
    blocking(move || builder.finish()).await
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| "the snapshot file store builder stopped".to_owned())?
}
