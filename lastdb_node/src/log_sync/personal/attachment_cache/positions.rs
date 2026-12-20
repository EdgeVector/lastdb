//! A linked file has no native row. Retain a small, authenticated reference
//! by signed version before its only local encrypted upload leaves the spool.

use super::super::{
    attachment_index::{position_data, Row, MAX_BYTES},
    attachment_name,
    snapshot_state::file_of,
};
use super::{Position, Source, MAX_HINT};
use crate::offline_home::{self as disk, Directory};
use fold_db::crypto::unified::{derive, open, seal};
use rustix::fs::{self, Mode};
use rustix::io::Errno;
use std::path::Path;
use zeroize::Zeroizing;

const DIRECTORY: &str = "attachment-versions";
const DISK: &str = "cannot access private linked file references";
const INVALID: &str = "invalid linked file reference";

struct Address {
    name: String,
    key: Zeroizing<[u8; 32]>,
    bound: Vec<u8>,
}

impl Address {
    fn new(db: &str, key: &[u8; 32], position: &Position) -> Result<Self, String> {
        Ok(Self::bound(key, position_data(db, position)?))
    }

    fn bound(key: &[u8; 32], bound: Vec<u8>) -> Self {
        let name = derive(key, "lastdb/attachment-versions/address/v1", &bound);
        Self {
            name: app_identity_crypto::hex_lower(&name[..]),
            key: derive(key, "lastdb/attachment-versions/key/v1", &bound),
            bound,
        }
    }

    fn read(
        &self,
        dir: &Directory,
        position: &Position,
    ) -> Result<Option<(String, Source)>, String> {
        let Some(stored) = dir.read(&self.name).map_err(|_| DISK)? else {
            return Ok(None);
        };
        if stored.len() > MAX_HINT {
            return Err(INVALID.into());
        }
        let bytes = Zeroizing::new(open(&self.key, &self.bound, &stored).map_err(|_| INVALID)?);
        let (digest, source): (String, Source) =
            serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
        valid(&digest, &source, position)?;
        Ok(Some((digest, source)))
    }
}

fn valid(digest: &str, source: &Source, position: &Position) -> Result<(), String> {
    if source.position.as_ref() != Some(position)
        || !relay_protocol::is_hex64(digest)
        || !relay_protocol::is_hex64(&source.blob_id)
        || source
            .file_name
            .as_deref()
            .is_some_and(|s| !relay_protocol::is_hex64(s))
        || !(disk_format::versions::ENVELOPE_OVERHEAD..=MAX_BYTES).contains(&source.bytes)
    {
        return Err(INVALID.into());
    }
    Ok(())
}

fn directory(home: &Path, db: &str, create: bool) -> Result<Option<Directory>, String> {
    let path = std::path::absolute(file_of(home, db, DIRECTORY)).map_err(|_| DISK)?;
    if create {
        let root = attachment_name::ensure_root(home, db)?;
        let parent = disk::open_directory(&std::path::absolute(root).map_err(|_| DISK)?)?;
        disk::require_owned_directory(&parent)?;
        match fs::mkdirat(&parent, DIRECTORY, Mode::from_bits_truncate(0o700)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(_) => return Err(DISK.into()),
        }
        parent.sync_all().map_err(|_| DISK)?;
    } else if std::fs::symlink_metadata(&path)
        .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
    {
        return Ok(None);
    }
    let held = disk::open_directory(&path)?;
    disk::require_mode_0700_directory(&held, DISK)?;
    let dir = Directory::open(&path).map_err(|_| DISK)?;
    Ok(Some(dir))
}

pub(in crate::log_sync::personal) fn by_position(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    position: &Position,
) -> Result<Option<(String, Source)>, String> {
    let address = Address::new(db, key, position)?;
    let Some(dir) = directory(home, db, false)? else {
        return Ok(None);
    };
    address.read(&dir, position)
}

/// Retries can confirm this exact version again. They can never replace a
/// different reference, even if another worker publishes it concurrently.
pub(in crate::log_sync::personal) fn keep_position(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    digest: &str,
    source: &Source,
) -> Result<(), String> {
    let position = source.position.as_ref().ok_or(INVALID)?;
    valid(digest, source, position)?;
    let address = Address::new(db, key, position)?;
    let dir = directory(home, db, true)?.ok_or(DISK)?;
    if let Some((held, previous)) = address.read(&dir, position)? {
        if held != digest || previous != *source {
            return Err("conflicting linked file references for one signed version".into());
        }
        return Ok(());
    }
    let bytes = Zeroizing::new(serde_json::to_vec(&(digest, source)).map_err(|_| INVALID)?);
    let stored = seal(&address.key, &address.bound, &bytes).map_err(|_| INVALID)?;
    if stored.len() > MAX_HINT {
        return Err(INVALID.into());
    }
    dir.publish(&address.name, None, &stored)
        .map_err(|_| DISK.into())
}

/// Link the private filename back to the confirmed signed position. The
/// position receipt remains authoritative. A reverse lookup by itself is
/// never sufficient to retire bytes, even with a current signed snapshot.
fn upload_address(db: &str, key: &[u8; 32], creation: &str, name: &str) -> Result<Address, String> {
    if !relay_protocol::is_hex64(name) {
        return Err(INVALID.into());
    }
    let bound =
        serde_json::to_vec(&("private-upload-v1", db, creation, name)).map_err(|_| INVALID)?;
    Ok(Address::bound(key, bound))
}

pub(super) fn remember_upload(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    creation: &str,
    source: &Source,
    entry: &str,
) -> Result<(), String> {
    let name = source.file_name.as_deref().ok_or(INVALID)?;
    let position = source.position.as_ref().ok_or(INVALID)?;
    let address = upload_address(db, key, creation, name)?;
    save(home, db, &address, &(position, entry))
}

pub(in crate::log_sync::personal) fn confirmed_upload(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    creation: &str,
    name: &str,
) -> Result<Option<(Source, String)>, String> {
    let Some(dir) = directory(home, db, false)? else {
        return Ok(None);
    };
    let address = upload_address(db, key, creation, name)?;
    let Some(data) = dir.read(&address.name).map_err(|_| DISK)? else {
        return Ok(None);
    };
    if data.len() > MAX_HINT {
        return Err(INVALID.into());
    }
    let bytes = Zeroizing::new(open(&address.key, &address.bound, &data).map_err(|_| INVALID)?);
    let (position, entry): (Position, String) =
        serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    let Some((_, source)) = Address::new(db, key, &position)?.read(&dir, &position)? else {
        return Ok(None);
    };
    if source.file_name.as_deref() != Some(name) || !relay_protocol::is_hex64(&entry) {
        return Err(INVALID.into());
    }
    Ok(Some((source, entry)))
}

/// A native snapshot seed has no signed upload position. Some older
/// snapshots also reused a different write's encrypted content. Preserve
/// the original source separately from the position of the recovered slot.
fn recovery_address(
    db: &str,
    key: &[u8; 32],
    path: &str,
    position: Option<&Position>,
) -> Result<Address, String> {
    // The last two components are a changes-list position local to the
    // snapshot writer. The record address before them is portable.
    let (prefix, _) = path.rsplit_once(':').ok_or(INVALID)?;
    let (record, _) = prefix.rsplit_once(':').ok_or(INVALID)?;
    let bound =
        serde_json::to_vec(&("snapshot-file-v1", db, record, position)).map_err(|_| INVALID)?;
    Ok(Address::bound(key, bound))
}

pub(in crate::log_sync::personal) fn recovered(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    path: &str,
    position: Option<&Position>,
) -> Result<Option<Row>, String> {
    let Some(dir) = directory(home, db, false)? else {
        return Ok(None);
    };
    let address = recovery_address(db, key, path, position)?;
    let Some(stored) = dir.read(&address.name).map_err(|_| DISK)? else {
        return Ok(None);
    };
    let plain = Zeroizing::new(open(&address.key, &address.bound, &stored).map_err(|_| INVALID)?);
    let mut row: Row = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
    if recovery_address(db, key, &row.path, position)?.bound != address.bound {
        return Err(INVALID.into());
    }
    row.path = path.to_owned();
    Ok(Some(row))
}

pub(in crate::log_sync::personal) fn keep_recovered(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    position: Option<&Position>,
    row: &Row,
) -> Result<(), String> {
    // Existing signed links remain usable without another metadata copy.
    if let Some(pos) = position {
        if let Some((digest, source)) = by_position(home, db, key, pos)? {
            if source == row.source && row.content_sha256.as_ref() == Some(&digest) {
                return Ok(());
            }
        }
    }
    let address = recovery_address(db, key, &row.path, position)?;
    save(home, db, &address, row)
}

fn save(
    home: &Path,
    db: &str,
    address: &Address,
    row: &impl serde::Serialize,
) -> Result<(), String> {
    let dir = directory(home, db, true)?.ok_or(DISK)?;
    let existing = dir.read(&address.name).map_err(|_| DISK)?;
    let bytes = Zeroizing::new(serde_json::to_vec(row).map_err(|_| INVALID)?);
    if let Some(previous) = &existing {
        let old =
            Zeroizing::new(open(&address.key, &address.bound, previous).map_err(|_| INVALID)?);
        if *old == *bytes {
            return Ok(());
        }
    }
    let sealed = seal(&address.key, &address.bound, &bytes).map_err(|_| INVALID)?;
    dir.publish(
        &address.name,
        existing.as_deref().map(Vec::as_slice),
        &sealed,
    )
    .map_err(|_| DISK.into())
}

/// The catalog authenticates this exact local record version and digest.
/// A saved upload target alone says nothing about remote availability.
fn seed_address(db: &str, key: &[u8; 32], path: &str, digest: &str) -> Result<Address, String> {
    let bound =
        serde_json::to_vec(&("linked-snapshot-seed-v1", db, path, digest)).map_err(|_| INVALID)?;
    Ok(Address::bound(key, bound))
}

pub(in crate::log_sync::personal) fn keep_seed(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    digest: &str,
    row: &Row,
) -> Result<(), String> {
    let address = seed_address(db, key, &row.path, digest)?;
    save(home, db, &address, row)
}

pub(in crate::log_sync::personal) fn seed_for(
    home: &Path,
    db: &str,
    key: &[u8; 32],
    path: &str,
    digest: &str,
) -> Result<Option<Row>, String> {
    let Some(dir) = directory(home, db, false)? else {
        return Ok(None);
    };
    let address = seed_address(db, key, path, digest)?;
    let Some(stored) = dir.read(&address.name).map_err(|_| DISK)? else {
        return Ok(None);
    };
    if stored.len() > MAX_HINT {
        return Err(INVALID.into());
    }
    let bytes = Zeroizing::new(open(&address.key, &address.bound, &stored).map_err(|_| INVALID)?);
    let row: Row = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    if row.path != path
        || row.source.position.is_some()
        || row.source.blob_id != row.sealed_sha256
        || !relay_protocol::is_hex64(&row.sealed_sha256)
    {
        return Err(INVALID.into());
    }
    Ok(Some(row))
}
