//! The store of a received database: where it is, and what the one open needs of it.
//!
//! Open-link registrations store the content key locally. The replica lives in
//! `replica/` beside the registration. Its store captures, as the owner's does,
//! so its head rows and signed-log rows commit the same way, and it has the
//! author every capturing store has (`database_author`). That author signs a
//! record write only for the owner, so this store changes only by the owner's
//! entries. The store is opened by the one open and held in the one table of the
//! host (`crate::host::databases`), as every store is.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cloud_backup_protocol::Id;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_pack::NODE_MARKER;
use zeroize::Zeroizing;

use crate::host::databases::{Captures, Entry, KeySource, Listed};
use crate::host::Host;
use crate::share_cache::{
    private_directory, Lock, Result, ShareCache, ShareCacheError, MANAGED_SHARE_DIRECTORY,
};

use super::{RegisteredShare, SNAPSHOT_ABSENT};

/// The open store of the received database `id` as a request sees it: none while the
/// database is held or its store is not open.
pub(crate) fn request_store(host: &Host, id: &Id) -> Result<Arc<FoldDB>> {
    match host.databases.find(id.as_str()) {
        Some(Ok(database)) => Ok(Arc::clone(&database.store)),
        Some(Err(_)) | None => Err(ShareCacheError::Unavailable),
    }
}

/// The directory of the replica store, beside the registration.
const REPLICA: &str = "replica";

/// The open store of the received database `id`, from the table of the host, held or not:
/// the sync of the database uses it.
pub(crate) fn receiver_store(host: &Host, id: &Id) -> Result<Arc<FoldDB>> {
    host.databases
        .get(id.as_str())
        .map(|database| Arc::clone(&database.store))
        .ok_or(ShareCacheError::Unavailable)
}

/// The directory of the replica store of `id`. Nothing is created.
pub(crate) fn replica_dir(home: &Path, id: &Id) -> Result<PathBuf> {
    let home = home
        .canonicalize()
        .map_err(|_| ShareCacheError::Unavailable)?;
    Ok(home
        .join(MANAGED_SHARE_DIRECTORY)
        .join(id.as_str())
        .join(REPLICA))
}

/// What the one open needs of the received database `share`: the folder of its replica,
/// the read key of its link and the owner the link names. `None` for a registration that
/// is not on the signed log, and for one whose replica may not open yet: an open must not
/// make the node marker before the registration says the store may start empty.
pub(crate) fn entry_of(home: &Path, share: &RegisteredShare) -> Result<Option<Entry>> {
    let id = &share.id;
    if !share.signed_log
        || mutation_log::DatabaseId::from_hex(id.as_str()).is_err()
        || !store_ready(home, id)?
    {
        return Ok(None);
    }
    let owner = mutation_log::NodeKey::from_hex(share.publisher.as_str())
        .map_err(|_| ShareCacheError::Invalid("publisher"))?;
    Ok(Some(Entry {
        id: id.as_str().to_owned(),
        folder: store_dirs(home, id)?,
        keys: KeySource::Link {
            key: content_material(home, id)?,
            owner,
        },
        captures: Captures::Always,
        may_be_new: true,
    }))
}

/// Every received database of `home` whose store may open: its id, and its entry or why it
/// has none. `Err` when the registry itself cannot be listed.
pub(crate) fn entries(home: &Path) -> Result<Vec<Listed>> {
    let mut entries = Vec::new();
    for share in super::list(home)? {
        let id = share.id.as_str().to_owned();
        match entry_of(home, &share) {
            Ok(Some(entry)) => entries.push((id, Ok(entry))),
            Ok(None) => {}
            Err(error) => entries.push((
                id,
                Err(format!(
                    "its registration or its store cannot be read: {error}"
                )),
            )),
        }
    }
    Ok(entries)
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
