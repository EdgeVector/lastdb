//! Rebuild the staged file store from the sealed blobs bound to the signed snapshot.

use std::path::Path;

use fold_db::storage::disk_pack::snapshot::FileStoreBuilder;
use zeroize::Zeroizing;

use super::attachment_index::{self, MAX_BYTES};
use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest::Manifest;
use super::{attachment_name, file_store};
use crate::log_sync::relay::RelayClient;

/// Rebuild one file at a time. A failed download or write aborts the entire staged
/// snapshot. Nothing is opened for use until the final store has been synced.
pub(super) async fn restore(
    client: &RelayClient,
    stream: &SnapshotStream<'_>,
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    let db = stream.database_id;
    let key = stream.content_key;
    let rows = attachment_index::read(client, db, key, list).await?;
    // One object may serve multiple records. The new local store must fit
    // every row even though the signed list counts each object only once.
    let needed = rows
        .iter()
        .try_fold(0u64, |n, r| {
            let copies = if client.uses_named_files() && r.source.file_name.is_some() {
                2
            } else {
                1
            };
            n.checked_add(r.source.bytes.checked_mul(copies)?)
        })
        .ok_or("attachment size overflow")?;
    if let Ok(fs) = rustix::fs::statvfs(data) {
        if fs.f_bavail.saturating_mul(fs.f_frsize) < needed {
            return Err("not enough space to reconstruct the snapshot attachments".into());
        }
    }
    let destination = data.to_path_buf();
    let store_key = Zeroizing::new(*key);
    let mut builder = blocking(move || FileStoreBuilder::new(&destination, &store_key)).await?;
    let root = if client.uses_named_files() && rows.iter().any(|r| r.source.file_name.is_some()) {
        let home = stream.home.to_owned();
        let id = db.to_owned();
        Some(blocking(move || attachment_name::ensure_root(&home, &id)).await?)
    } else {
        None
    };
    for row in rows {
        let path = row.path.clone();
        let sealed = verified_row(client, db, key, root.clone(), row).await?;
        builder = blocking(move || {
            builder.put(&path, &sealed)?;
            Ok(builder)
        })
        .await?;
    }
    blocking(move || builder.finish()).await
}

/// Recover the original encrypted file first. Only a verified native value
/// can reach the typed FileStoreBuilder in the caller.
async fn verified_row(
    client: &RelayClient,
    db: &str,
    key: &[u8; 32],
    root: Option<std::path::PathBuf>,
    row: attachment_index::Row,
) -> Result<Vec<u8>, String> {
    let source = &row.source;
    if source.bytes == 0 || source.bytes > MAX_BYTES {
        return Err("a snapshot file has an invalid sealed length".into());
    }
    // blob_get_bytes verifies the exact length and SHA-256 of the downloaded
    // object. open_row checks that it reconstructs the expected local row.
    let named = root.zip(source.file_name.clone());
    let local = if let Some((dir, name)) = named.clone() {
        let id = source.blob_id.clone();
        let len = source.bytes;
        blocking(move || {
            let Some(path) = file_store::find(&dir, &name, &id, len)? else {
                return Ok(None);
            };
            crate::profile::private_fs::read_limited(&path, len as usize)
                .map_err(|_| "cannot read the stored attachment".to_owned())
        })
        .await?
    } else {
        None
    };
    let downloaded = local.is_none();
    let bytes = match local {
        Some(bytes) => bytes,
        None => {
            client
                .blob_get_bytes(db, &source.blob_id, source.bytes)
                .await?
        }
    };
    let database_id = db.to_owned();
    let row_key = Zeroizing::new(*key);
    blocking(move || {
        let sealed = attachment_index::open_row(&database_id, &row_key, &row, &bytes)?;
        if let Some((dir, name)) = named.filter(|_| downloaded) {
            file_store::keep(&dir, &name, &row.source.blob_id, &bytes)?;
        }
        drop(bytes);
        Ok(sealed)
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
