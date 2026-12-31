//! Prepare the file store of a staged database.

use std::path::Path;

use fold_db::storage::disk_pack::snapshot::FileStoreBuilder;
use zeroize::Zeroizing;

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
