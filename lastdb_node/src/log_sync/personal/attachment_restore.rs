//! Rebuild the staged file store from the sealed blobs bound to the signed snapshot.

use std::path::Path;

use fold_db::storage::disk_pack::snapshot::FileStoreBuilder;
use zeroize::Zeroizing;

use super::attachment_index::{self, MAX_BYTES};
use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest::Manifest;
use crate::log_sync::relay::RelayClient;

pub(super) fn installed_size(client: &RelayClient, list: &Manifest) -> (usize, u64) {
    if list.version == attachment_index::VERSION && client.uses_named_files() {
        list.files
            .iter()
            .filter(|file| {
                !file.path.starts_with(attachment_index::PREFIX)
                    && !file.path.starts_with(super::attachment_chunks::PREFIX)
            })
            .fold((0, 0u64), |(count, bytes), file| {
                (count + 1, bytes.saturating_add(file.bytes))
            })
    } else {
        (list.files.len(), list.bytes())
    }
}

/// Install only the verified index on hosted relays, including temporary
/// schema recovery. Legacy local relays still need the native file rows.
pub(super) async fn restore(
    client: &RelayClient,
    stream: &SnapshotStream<'_>,
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    let db = stream.database_id;
    let key = stream.content_key;
    if client.uses_named_files() {
        // Only the signed index travels during restore. Store it with this
        // exact generation so rollback restores the earlier references too.
        let (rows, index) = attachment_index::load(client, db, key, list)
            .await?
            .ok_or("the snapshot attachment index is missing")?;
        return install_index(data, key, !rows.is_empty(), index).await;
    }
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

/// Give a staged record store an empty file store, and its verified attachment index when
/// that names any file.
pub(super) async fn install_index(
    data: &Path,
    key: &[u8; 32],
    names_files: bool,
    index: Vec<u8>,
) -> Result<(), String> {
    let destination = data.to_owned();
    let key = Zeroizing::new(*key);
    blocking(move || {
        FileStoreBuilder::new(&destination, &key)?.finish()?;
        if names_files {
            super::attachment_links::install(&destination, &index)?;
        }
        Ok(())
    })
    .await
}

/// A snapshot may already contain a missing-file notice. Protect the
/// staged home before publication, even when the notice log was trimmed.
pub(super) async fn protect(data: &Path, key: &[u8; 32]) -> Result<(), String> {
    let data = data.to_owned();
    let key = Zeroizing::new(*key);
    blocking(move || {
        fold_db::storage::disk_pack::snapshot::DatabaseSnapshot::protect_restored_files(&data, &key)
    })
    .await
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| "the snapshot file store builder stopped".to_owned())?
}
