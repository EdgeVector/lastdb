//! Open the replica of a received database.
//!
//! Open-link registrations store the content key locally. The replica lives in
//! `replica/` beside the registration. Its store captures, as the owner's does,
//! so its head rows and signed-log rows commit the same way, but its author
//! refuses every record and file capture: a member signs nothing that counts,
//! and its store changes only by the owner's entries.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cloud_backup_protocol::Id;
use fold_db::crypto::E2eKeys;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::config::DatabaseConfig;
use fold_db::storage::disk_backup::accepted::{CaptureAuthor, LocalEntry, SignedLocal};
use fold_db::storage::disk_pack::NODE_MARKER;
use zeroize::{Zeroize, Zeroizing};

use crate::host::Host;
use crate::share_cache::{
    private_directory, Lock, Result, ShareCache, ShareCacheError, MANAGED_SHARE_DIRECTORY,
};

use super::SNAPSHOT_ABSENT;

/// The directory of the replica store, beside the registration.
const REPLICA: &str = "replica";

/// Open the signed-log store for `id`. The same handle is reused.
pub(crate) async fn receiver_store(host: &Host, id: &Id) -> Result<Arc<FoldDB>> {
    let share = super::resolve(&host.home, id.as_str())?.ok_or(ShareCacheError::Unavailable)?;
    if !share.signed_log || share.id.as_str() != id.as_str() {
        return Err(ShareCacheError::Invalid("database id"));
    }
    let mut open = host.received.lock().await;
    if let Some(store) = open.get(id.as_str()) {
        return Ok(Arc::clone(store));
    }
    // A read must not create the node marker before sync installs the snapshot.
    if !store_ready(&host.home, id)? {
        return Err(ShareCacheError::Unavailable);
    }
    let store = open_receiver(host, id).await?;
    open.insert(id.as_str().to_owned(), Arc::clone(&store));
    Ok(store)
}

/// The directory a restore installs the owner's snapshot of `id` in, beside the replica.
pub(crate) fn replica_staging(home: &Path, id: &Id) -> Result<PathBuf> {
    Ok(store_dirs(home, id)?.with_file_name(format!("{REPLICA}.restore")))
}

/// Finish a move that a stop cut between its two steps: the replica was moved aside and the
/// installed files were not moved in. Nothing happens in any other state.
pub(crate) fn resume_install(home: &Path, id: &Id) -> Result<()> {
    let data = store_dirs(home, id)?;
    let staged = data.with_file_name(format!("{REPLICA}.restore"));
    if !regular_file(&staged.join(NODE_MARKER))? || regular_file(&data.join(NODE_MARKER))? {
        return Ok(());
    }
    fs::rename(&staged, &data).map_err(|_| ShareCacheError::Io)
}

/// Put the store files installed in `staged` in the place of the replica of `id`: close the
/// store, move its files aside, move the staged files in, and open the replica. The old files
/// are removed once the new store is open. A failed move opens the old replica again. Startup
/// calls it before the node serves (`log_sync` catch-up), so no request holds the store it closes.
pub(crate) async fn install_replica(host: &Host, id: &Id, staged: &Path) -> Result<Arc<FoldDB>> {
    let data = store_dirs(&host.home, id)?;
    let old = data.with_file_name(format!("{REPLICA}.old"));
    let mut open = host.received.lock().await;
    if let Some(store) = open.remove(id.as_str()) {
        let _ = store.shutdown().await;
    }
    let swapped = crate::host::owned::swap_in(&data, &old, staged);
    let store = open_receiver(host, id).await?;
    open.insert(id.as_str().to_owned(), Arc::clone(&store));
    drop(open);
    if let Err(error) = swapped {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the restored replica could not be moved in");
        return Err(ShareCacheError::Io);
    }
    let _ = fs::remove_dir_all(&old);
    Ok(store)
}

async fn open_receiver(host: &Host, id: &Id) -> Result<Arc<FoldDB>> {
    let keys = content_keys(&host.home, id)?;
    let data = store_dirs(&host.home, id)?;
    let device =
        crate::device_identity::device_id(&host.home).map_err(|_| ShareCacheError::Unavailable)?;
    let author: Arc<dyn CaptureAuthor> = Arc::new(MemberAuthor {
        device_hex: device.to_hex(),
    });
    fold_db::fold_db_core::factory::create_fold_db_with_options(
        &DatabaseConfig::local(data),
        &keys,
        &host.keypair,
        fold_db::fold_db_core::factory::FoldDbOptions {
            capture_accepted: true,
            capture_author: Some(author),
        },
    )
    .await
    .map_err(|_| ShareCacheError::Unavailable)
}

/// The author of a replica store: it refuses every record and file write the
/// store would capture. The member's proposals reach the replica's spool through
/// `append_log_entry` (`log_sync::proposal`), which signs them itself and does
/// not ask this author.
struct MemberAuthor {
    device_hex: String,
}

const MEMBER_WRITE: &str = "a received database changes only by the owner's entries";

impl CaptureAuthor for MemberAuthor {
    fn device(&self) -> &str {
        &self.device_hex
    }

    fn seal_file(&self, _seq: u64, _plain: &[u8]) -> std::result::Result<Vec<u8>, String> {
        Err(MEMBER_WRITE.into())
    }

    fn sign(
        &self,
        _previous: Option<&LocalEntry>,
        _order: u64,
        _body: &[u8],
        _file_sha256: Option<&str>,
        _note: Option<&[u8]>,
    ) -> std::result::Result<SignedLocal, String> {
        Err(MEMBER_WRITE.into())
    }
}

/// Content key for a received open-link registration.
pub(crate) fn content_material(home: &Path, id: &Id) -> Result<Zeroizing<[u8; 32]>> {
    let cache = ShareCache::open_managed(home, false)?.ok_or(ShareCacheError::Unavailable)?;
    let entry = cache.entry(id, false)?;
    let _pointer = entry.lock(Lock::PointerRead)?;
    let (registration, _) = entry.load()?;
    let registration = registration.ok_or(ShareCacheError::Unavailable)?;
    cache.require_management(&registration)?;
    registration.link_key()
}

fn content_keys(home: &Path, id: &Id) -> Result<E2eKeys> {
    let mut key = content_material(home, id)?;
    let keys = E2eKeys::from_content_key(*key).map_err(|_| ShareCacheError::Unavailable)?;
    key.zeroize();
    Ok(keys)
}

fn store_ready(home: &Path, id: &Id) -> Result<bool> {
    let home = home
        .canonicalize()
        .map_err(|_| ShareCacheError::Unavailable)?;
    let entry = home.join(MANAGED_SHARE_DIRECTORY).join(id.as_str());
    if regular_file(&entry.join(REPLICA).join(NODE_MARKER))? {
        return Ok(true);
    }
    regular_file(&entry.join(SNAPSHOT_ABSENT))
}

fn regular_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            Err(ShareCacheError::Invalid("database store"))
        }
        Ok(meta) => Ok(meta.is_file()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(ShareCacheError::Unavailable),
    }
}

fn store_dirs(home: &Path, id: &Id) -> Result<PathBuf> {
    let home = home
        .canonicalize()
        .map_err(|_| ShareCacheError::Unavailable)?;
    let entry = home.join(MANAGED_SHARE_DIRECTORY).join(id.as_str());
    private_directory(&entry, false)?;
    let data = entry.join(REPLICA);
    private_directory(&data, true)?;
    Ok(data)
}
