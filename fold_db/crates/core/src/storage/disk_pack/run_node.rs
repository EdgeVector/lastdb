//! Node home creation, `O_NOFOLLOW` file helpers, format admission, and v2 run home opening.

use super::store_marker::read_stopped_node_profile;
use super::{kv, map, native_routing, PackRuntime, StorageError, StorageResult};
use crate::storage::content_key_proof;
use crate::storage::current_keys::{JOURNAL_RETIRED, META_PFX};
use crate::storage::format::metadata::{
    initial_local_author, validate_local_author, LOCAL_AUTHOR_KEY,
};
use crate::storage::format::{
    CREATION_INTENT, CURRENT_KEY_FORMAT_KEY, CURRENT_KEY_FORMAT_VALUE, HOME_FORMAT_FILE,
    LAYOUT_FILE, LOCAL_DIR, MAIN_NAMESPACE, METADATA_NAMESPACE, RECORDS_COLLECTION, RECORD_PROFILE,
    STAGED_HOME_FORMAT_FILE, STAGED_LAYOUT_FILE, STORE_BLOBS_LABEL, STORE_RECORDS_LABEL,
};
use lastdb_model::field_key_codec::current_key_format;
use lastdb_model::kind_partition::exact_prefix_bounds;
use laststore::disk_run::home::{HomeMutation, ReadBudget, RunHome, RunRead, LOCK};
use os_compat::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::fs::{self, DirBuilder, File, Metadata, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;

pub use crate::storage::format::{CAS_DIR, RUN_DIR};

pub(in crate::storage) fn is_private_meta(meta: &Metadata) -> bool {
    meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0
}

pub(in crate::storage) fn private_dir_status(path: &Path) -> std::io::Result<Option<bool>> {
    match fs::symlink_metadata(path) {
        Ok(info) => Ok(Some(info.is_dir() && is_private_meta(&info))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(in crate::storage) fn create_private_dir(path: &Path) -> std::io::Result<()> {
    DirBuilder::new().mode(0o700).create(path)
}

pub(in crate::storage) fn open_nofollow_read(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

/// True when nothing holds the store in the folder `data` open: no store of this process, and
/// no other process. An open store holds an exclusive lock on the lock file of each of its
/// homes (the records and the file blobs) until its last handle
/// drops. That can be later than its shutdown: a step that runs beside the store (a cleanup
/// step) holds a handle until the step ends. This takes
/// each lock and lets it go at once, so call it only when nothing opens the store meanwhile.
pub fn store_is_released(data: &Path) -> std::io::Result<bool> {
    let homes = [data.join(RUN_DIR), data.join(CAS_DIR)];
    for home in homes {
        let lock = match open_nofollow_read(&home.join(LOCK)) {
            Ok(lock) => lock,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        match os_compat::try_lock(&lock) {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Ok(false),
            Err(fs::TryLockError::Error(error)) => return Err(error),
        }
    }
    Ok(true)
}

pub(in crate::storage) fn open_private_write(
    path: &Path,
    create_new: bool,
) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    if create_new {
        opts.create_new(true);
    } else {
        opts.create(true).truncate(true);
    }
    opts.open(path)
}

pub(super) fn bad_admission(text: &str) -> StorageError {
    StorageError::invalid(format!("node range admission: {text}"))
}

fn refuse_journal(main: &mut RunRead) -> StorageResult<()> {
    let prefixes = META_PFX.iter().map(|&prefix| (METADATA_NAMESPACE, prefix));
    for (namespace, prefix) in
        prefixes.chain([(MAIN_NAMESPACE, disk_format::kv::RETIRED_ADE_PREFIX)])
    {
        let (_, end) = exact_prefix_bounds(prefix);
        let collection = native_routing::collection_for_namespace(namespace);
        let mut range = main
            .administrative_range(collection, prefix.as_bytes(), end.as_bytes())
            .map_err(map)?;
        if !range.next_page(1).map_err(map)?.records.is_empty() {
            return Err(StorageError::RetiredFormat(JOURNAL_RETIRED));
        }
    }
    Ok(())
}

fn admit_stopped_home_inner(
    root: &Path,
    key: &[u8; 32],
    validate_author: bool,
) -> StorageResult<u16> {
    let version = read_stopped_node_profile(root)?;
    let budget = ReadBudget::new(8 << 20, 64);
    let mut main =
        RunRead::open_existing(&root.join(RUN_DIR), &home_key(key), budget).map_err(map)?;
    RunRead::open_existing(&root.join(CAS_DIR), &cas_key(key), budget).map_err(map)?;
    let coords = [
        (RECORDS_COLLECTION, CURRENT_KEY_FORMAT_KEY.as_bytes()),
        (content_key_proof::NAMESPACE, content_key_proof::KEY),
        if validate_author {
            (METADATA_NAMESPACE, LOCAL_AUTHOR_KEY.as_bytes())
        } else {
            (content_key_proof::NAMESPACE, content_key_proof::KEY)
        },
    ]
    .map(|(collection, raw_key)| (collection.to_owned(), native_routing::encode(raw_key)));
    let rows = main
        .get_many_bounded(&coords, 8192)
        .map_err(map)?
        .into_iter()
        .collect::<laststore::Result<Vec<_>>>()
        .map_err(map)?;
    let [fmt, proof, author]: [Option<Vec<u8>>; 3] = rows
        .try_into()
        .map_err(|_| bad_admission("the account/format proof batch is incomplete"))?;
    let marker = fmt
        .as_deref()
        .ok_or_else(|| bad_admission("the logical format is absent"))?;
    if version != RECORD_PROFILE || !current_key_format(marker) {
        return Err(bad_admission(
            "the logical format differs from the node marker",
        ));
    }
    if validate_author {
        validate_local_author(author.as_deref())?;
    }
    let stored_proof = proof
        .as_deref()
        .ok_or_else(|| bad_admission("the account proof is absent"))?;
    content_key_proof::verify(key, stored_proof)?;
    refuse_journal(&mut main).map(|()| version)
}

pub(in crate::storage) fn admit_stopped_home(root: &Path, key: &[u8; 32]) -> StorageResult<u16> {
    admit_stopped_home_inner(root, key, true)
}

pub(in crate::storage) fn admit_restored(root: &Path, key: &[u8; 32]) -> StorageResult<u16> {
    admit_stopped_home_inner(root, key, false)
}

/// The key of the records store: `derive(read key, "store.records", empty)`.
pub(in crate::storage) fn home_key(node_key: &[u8; 32]) -> zeroize::Zeroizing<[u8; 32]> {
    unified_crypto::derive(node_key, STORE_RECORDS_LABEL, &[])
}

/// The key of the file blob store: `derive(read key, "store.blobs", empty)`.
pub(in crate::storage) fn cas_key(node_key: &[u8; 32]) -> zeroize::Zeroizing<[u8; 32]> {
    unified_crypto::derive(node_key, STORE_BLOBS_LABEL, &[])
}

pub(in crate::storage) fn local_refs_key(node_key: &[u8; 32]) -> zeroize::Zeroizing<[u8; 32]> {
    unified_crypto::derive(node_key, disk_format::crypto::STORE_FILE_REFS_LABEL, &[])
}

pub(super) fn creation_stopped(path: &Path) -> StorageResult<bool> {
    Ok(path.join(CREATION_INTENT).try_exists()? && !path.join(LAYOUT_FILE).try_exists()?)
}

pub(super) fn require_key(node_key: Option<&[u8; 32]>) -> StorageResult<&[u8; 32]> {
    node_key.ok_or_else(|| StorageError::invalid("a format v2 node home needs the encryption key"))
}

pub(super) fn initialize_home(home: &RunHome, node_key: &[u8; 32]) -> StorageResult<()> {
    let author = initial_local_author(home.identity())?;
    let proof = content_key_proof::create(node_key)?;
    let items = [
        (
            MAIN_NAMESPACE,
            CURRENT_KEY_FORMAT_KEY.as_bytes(),
            CURRENT_KEY_FORMAT_VALUE.to_vec(),
        ),
        (content_key_proof::NAMESPACE, content_key_proof::KEY, proof),
        (METADATA_NAMESPACE, LOCAL_AUTHOR_KEY.as_bytes(), author),
    ];
    let ops = items
        .into_iter()
        .map(|(ns, k, body)| {
            let (col, key) = kv::coordinate(ns, k);
            HomeMutation::new(col, key, Some(body))
        })
        .collect();
    home.commit(ops).map_err(map)
}

pub(super) fn clean_stopped_creation(path: &Path) -> StorageResult<()> {
    let mut partial = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let (kind, fname) = (entry.file_type()?, entry.file_name());
        let name = fname.to_str().unwrap_or_default();
        if kind.is_file() && name == CREATION_INTENT {
            continue;
        }
        let is_tmp = |home| {
            name.strip_prefix('.')
                .and_then(|rest| rest.strip_prefix(home))
                .is_some_and(|rest| rest.starts_with(".create-"))
        };
        let run_home = [RUN_DIR, CAS_DIR]
            .into_iter()
            .any(|h| name == h || is_tmp(h))
            || name == LOCAL_DIR;
        let staged = name == STAGED_LAYOUT_FILE
            || name == STAGED_HOME_FORMAT_FILE
            || name == HOME_FORMAT_FILE;
        if (kind.is_dir() && run_home) || (kind.is_file() && staged) {
            partial.push((entry.path(), kind.is_dir()));
        } else {
            let lossy = fname.to_string_lossy();
            return Err(StorageError::invalid(format!(
                "creation stopped beside unexpected entry {lossy}; move it away and retry"
            )));
        }
    }
    for (entry_path, is_dir) in partial {
        if is_dir {
            fs::remove_dir_all(&entry_path)?;
        } else {
            fs::remove_file(&entry_path)?;
        }
    }
    Ok(())
}

impl PackRuntime {
    /// Process-unique id of this open runtime instance, distinct across reopen and snapshot replace.
    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    /// The folder of this store: the one that holds `records` and `blobs`.
    pub fn folder(&self) -> Option<std::path::PathBuf> {
        self.physical
            .path()
            .parent()
            .map(std::path::Path::to_path_buf)
    }
}
