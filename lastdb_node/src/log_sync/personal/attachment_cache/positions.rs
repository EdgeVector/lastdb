//! A linked file has no native row. Retain a small, authenticated reference
//! by signed version before its only local encrypted upload leaves the spool.

use super::super::{
    attachment_index::{position_data, MAX_BYTES},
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
        let bound = position_data(db, position)?;
        let name = derive(key, "lastdb/attachment-versions/address/v1", &bound);
        Ok(Self {
            name: app_identity_crypto::hex_lower(&name[..]),
            key: derive(key, "lastdb/attachment-versions/key/v1", &bound),
            bound,
        })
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
