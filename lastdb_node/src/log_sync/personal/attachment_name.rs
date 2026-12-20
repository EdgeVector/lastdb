//! Private file names are derived from the signed write, never from a local
//! changes-list position or a user-supplied filename. The signed digest still
//! authenticates the exact bytes of the upload independently of its name.

use fold_db::crypto::unified::{derive, log_seal_bound};
use fold_db::storage::disk_backup::accepted::EntryFile;
use fold_db::storage::disk_pack::snapshot::FileStoreBuilder;
use mutation_log::{DatabaseId, EntryHeader, SealOpener, SignedEntry, StreamKind};
use rustix::fs::{self, Mode};
use rustix::io::Errno;
use std::fs::File;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

use super::{file_store, outgoing::Batch, snapshot_state, Ctx};
use crate::accepted_body::{self, Change, RecordChange, RecordFile};
use crate::offline_home as disk;
use crate::personal_seal::Sealer;

const INVALID: &str = "a signed record file has no valid attachment address";
const MISMATCH: &str = "the upload files do not match their signed entries";

/// Both ends use the original signed header, including the writer of a shared
/// record. The storage key encodes both hash and range, including absent parts.
pub(super) fn for_change(
    sealer: &Sealer,
    header: &EntryHeader,
    change: &RecordChange,
) -> Result<String, String> {
    let mutation = &change.mutation;
    if !matches!(change.file, RecordFile::Put(_))
        || header.seq == 0
        || mutation.schema_name.is_empty()
        || mutation.key_value.hash.as_deref().is_none_or(str::is_empty)
        || mutation
            .key_value
            .range
            .as_deref()
            .is_some_and(str::is_empty)
    {
        return Err(INVALID.into());
    }
    let mut address = log_seal_bound(
        header.database_id.as_bytes(),
        header.signer.as_bytes(),
        header.stream.as_bytes(),
        header.seq,
    );
    address.extend_from_slice(&(mutation.schema_name.len() as u64).to_be_bytes());
    address.extend_from_slice(mutation.schema_name.as_bytes());
    address.extend_from_slice(mutation.key_value.to_storage_key().as_bytes());
    let name = derive(sealer.content_key(), "lastdb/record-file/v1", &address);
    Ok(app_identity_crypto::hex_lower(&name[..]))
}

/// The spool has verified the signed frame and its identity. Authenticate the
/// encrypted change before deriving a name for the file it names.
pub(super) fn for_entry(sealer: &Sealer, entry: &SignedEntry) -> Result<(String, u64), String> {
    let address = address(sealer, entry)?;
    Ok((address.name, address.bytes))
}

struct Address {
    name: String,
    linked: bool,
    bytes: u64,
}

fn address(sealer: &Sealer, entry: &SignedEntry) -> Result<Address, String> {
    let SignedEntry::Data { header, body } = entry else {
        return Err(INVALID.into());
    };
    if body.stream != StreamKind::Direct || body.file.is_none() {
        return Err(INVALID.into());
    }
    let plain = Zeroizing::new(sealer.open(header, &body.payload).ok_or(INVALID)?);
    let accepted = accepted_body::parse(&plain)?;
    let Change::Record(change) = accepted_body::classify(&accepted)? else {
        return Err(INVALID.into());
    };
    let file = accepted.file.as_ref().ok_or(INVALID)?;
    let bytes = file
        .size
        .and_then(|size| size.checked_add(super::files::ENVELOPE_OVERHEAD))
        .filter(|len| *len <= super::attachment_index::MAX_BYTES)
        .ok_or(INVALID)?;
    if file
        .sealed_sha256
        .as_deref()
        .is_some_and(|sha| !relay_protocol::is_hex64(sha))
    {
        return Err(INVALID.into());
    }
    // Capture signs the native sealed row digest for an owned file only.
    // A linked write has a marker and encrypted transfer, but no native row.
    Ok(Address {
        name: for_change(sealer, header, &change)?,
        linked: file.sealed_sha256.is_none(),
        bytes,
    })
}

/// A pre-capture row has no signed write. Its address comes from the native
/// store in the snapshot, never from the path of a linked file on the host.
pub(super) fn for_snapshot(
    key: &[u8; 32],
    database_id: &str,
    path: &str,
) -> Result<String, String> {
    if !FileStoreBuilder::supports_path(path) {
        return Err(INVALID.into());
    }
    let database = DatabaseId::from_hex(database_id).map_err(|_| INVALID)?;
    let mut address = database.as_bytes().to_vec();
    address.extend_from_slice(path.as_bytes());
    let name = derive(key, "lastdb/snapshot-file/v1", &address);
    Ok(app_identity_crypto::hex_lower(&name[..]))
}

/// Before the first transfer the database may have no sync state yet. Create
/// only its two fixed directory levels, relative to an owned, open home.
pub(super) fn ensure_root(home: &Path, database_id: &str) -> Result<PathBuf, String> {
    const DISK: &str = "cannot prepare the attachment sync directory";
    DatabaseId::from_hex(database_id).map_err(|_| INVALID)?;
    let absolute = std::path::absolute(home).map_err(|_| DISK)?;
    let mut dir = disk::open_directory(&absolute)?;
    disk::require_owned_directory(&dir)?;
    for part in [disk_format::layout::LOG_SYNC_DIR, database_id] {
        match fs::mkdirat(&dir, part, Mode::from_bits_truncate(0o700)) {
            Ok(()) => dir.sync_all().map_err(|_| DISK)?,
            Err(Errno::EXIST) => {}
            Err(_) => return Err(DISK.into()),
        }
        dir = File::from(fs::openat(&dir, part, disk::DIR_FLAGS, Mode::empty()).map_err(|_| DISK)?);
        disk::require_owned_directory(&dir)?;
    }
    Ok(snapshot_state::dir(home, database_id))
}

#[derive(Clone)]
pub(super) struct Transfer {
    pub(super) file: EntryFile,
    pub(super) name: Option<String>,
    pub(super) linked: bool,
}

impl Transfer {
    pub(super) fn upload(&self) -> crate::log_sync::send::UploadFile<'_> {
        crate::log_sync::send::UploadFile {
            blob_id: &self.file.sha256,
            path: &self.file.path,
            name: self.name.as_deref(),
        }
    }
}

/// Stage owned files in spool order. Stream a linked file straight from the
/// sealed spool, keeping the external link as its only permanent local copy.
pub(super) async fn stage(
    ctx: &Ctx<'_>,
    batch: &Batch,
    named: bool,
) -> Result<Vec<Transfer>, String> {
    let mut files: Vec<_> = batch
        .files
        .iter()
        .cloned()
        .map(|file| Transfer {
            file,
            name: None,
            linked: false,
        })
        .collect();
    if !named || files.is_empty() {
        return Ok(files);
    }
    let home = ctx.host.home.clone();
    let database_id = ctx.database_id.clone();
    let sealer = ctx.sealer.clone();
    let entries: Vec<_> = batch
        .entries
        .iter()
        .filter(|entry| matches!(entry, SignedEntry::Data { body, .. } if body.file.is_some()))
        .cloned()
        .collect();
    tokio::task::spawn_blocking(move || {
        if entries.len() != files.len() {
            return Err(MISMATCH.to_owned());
        }
        let root = ensure_root(&home, &database_id)?;
        for (entry, transfer) in entries.iter().zip(&mut files) {
            let file = &mut transfer.file;
            let SignedEntry::Data { body, .. } = entry else {
                return Err(MISMATCH.into());
            };
            if body.file.as_ref().ok_or(MISMATCH)?.to_hex() != file.sha256 {
                return Err(MISMATCH.into());
            }
            let address = address(&sealer, entry)?;
            if address.bytes != file.bytes {
                return Err(MISMATCH.into());
            }
            if !address.linked {
                file.path =
                    file_store::stage(&root, &address.name, &file.path, &file.sha256, file.bytes)?;
            }
            transfer.name = Some(address.name);
            transfer.linked = address.linked;
        }
        Ok(files)
    })
    .await
    .map_err(|_| "the attachment staging worker stopped".to_owned())?
}
