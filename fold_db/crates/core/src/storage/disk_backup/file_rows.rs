//! Snapshot file references use the existing sealed file rows. Run boundaries,
//! home identity and compaction history stay local to each file store.

use super::super::files;
use super::DatabaseSnapshot;
use crate::storage::disk_pack::{admit, native_routing, run_node};
use crate::storage::format::{
    metadata, CAS_COLLECTION, CAS_DIR, METADATA_NAMESPACE, RECORD_FILE_PREFIX,
};
use disk_format::versions::{ENVELOPE_VERSION, MIN_ENVELOPE_SIZE};
use lastdb_model::field_key_id::is_canonical_field_key_id;
use lastdb_model::portable_mutation::StreamId;
use lastdb_model::record_value::FileMarker;
use laststore::disk_run::home::{HomeMutation, ReadBudget, RunHome, RunRoot};
use laststore::disk_run::MAX_RUN_VALUE_BYTES;
use laststore::space::{reserve_space, SpacePolicy};
use sha2::{Digest, Sha256};
use std::path::Path;
use zeroize::Zeroizing;

/// Produce the file row that a native write of this attachment would store.
pub fn seal_file_row(key: &[u8; 32], plain: &[u8]) -> Result<Vec<u8>, String> {
    if plain.len() as u64 > crate::storage::MAX_RECORD_FILE_BYTES {
        return Err("snapshot attachment exceeds the native file limit".into());
    }
    metadata::seal_row(key, plain)
        .map(|(_, row)| row)
        .map_err(|error| error.to_string())
}

/// Authenticate and open an existing native attachment against its record.
pub fn open_file_row(
    key: &[u8; 32],
    marker: &FileMarker,
    sealed: &[u8],
) -> Result<Vec<u8>, String> {
    metadata::decrypt_file_row(key, marker, sealed).map_err(|error| error.to_string())
}

impl DatabaseSnapshot {
    /// Visit resident sealed rows in storage-key order. Reference-only
    /// captures may also have live records without a resident file row.
    pub fn visit_file_rows(
        &self,
        content_key: &[u8; 32],
        mut visit: impl FnMut(&str, &[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let (home, _stage) = files::open_pinned(&self.files_root, &self.files, content_key)
            .map_err(|error| error.to_string())?;
        visit_rows(&home, &home.current_root(), None, |path, sealed, _| {
            if self
                .omitted
                .get()
                .is_some_and(|omitted| omitted.contains_key(path))
            {
                return Ok(());
            }
            visit(path, sealed)
        })
    }

    /// Include the original signed file write, even when subsequent writes
    /// changed other fields. Pre-capture files have no signed position.
    pub fn visit_versioned_file_rows(
        &self,
        content_key: &[u8; 32],
        visit: impl FnMut(&str, &[u8], Option<metadata::ReplayStamp>) -> Result<(), String>,
    ) -> Result<(), String> {
        let (home, _stage) = files::open_pinned(&self.files_root, &self.files, content_key)
            .map_err(|error| error.to_string())?;
        let mut visit = visit;
        visit_rows(
            &home,
            &home.current_root(),
            Some(self),
            |path, sealed, stamp| {
                if self
                    .omitted
                    .get()
                    .is_some_and(|omitted| omitted.contains_key(path))
                {
                    return Ok(());
                }
                visit(path, sealed, stamp)
            },
        )
    }

    /// record_file_path and ReplayTarget::Record use the same SHA-256 of
    /// the canonical record address. The tail of the native path is a local
    /// changes-list position and can differ on every replica.
    pub(super) fn file_stamps<T>(
        &self,
        rows: &[(String, T)],
    ) -> Result<Vec<Option<metadata::ReplayStamp>>, String> {
        let (home, root) = &self.record_view;
        Self::file_stamps_at(home, root, rows)
    }

    pub(super) fn file_stamps_at<T>(
        home: &RunHome,
        root: &RunRoot,
        rows: &[(String, T)],
    ) -> Result<Vec<Option<metadata::ReplayStamp>>, String> {
        let collection = native_routing::collection_for_namespace(METADATA_NAMESPACE);
        let mut stamps = Vec::with_capacity(rows.len());
        let mut remaining = super::live_file_refs::MAX_REFERENCE_BYTES;
        for batch in rows.chunks(128) {
            let mut coords = Vec::with_capacity(batch.len());
            for (path, _) in batch {
                let address = path
                    .strip_prefix(RECORD_FILE_PREFIX)
                    .and_then(|key| key.split(':').nth(1))
                    .ok_or("invalid snapshot file key")?;
                let key = format!("{}record:{address}", metadata::FILE_SLOT);
                coords.push((
                    collection.to_owned(),
                    native_routing::encode(key.as_bytes()),
                ));
            }
            let mut read = home.read_root(root, ReadBudget::new(8 << 20, 4096));
            let values = read
                .get_many_bounded(&coords, 1 << 20)
                .map_err(|e| e.to_string())?;
            if values.len() != batch.len() {
                return Err("incomplete snapshot file metadata".into());
            }
            for value in values {
                let stamp = value
                    .map_err(|e| e.to_string())?
                    .map(|bytes| {
                        remaining = remaining
                            .checked_sub(bytes.len())
                            .ok_or("snapshot file metadata exceeds its size limit")?;
                        serde_json::from_slice::<metadata::ReplayStamp>(&bytes)
                            .map_err(|_| "invalid snapshot file metadata")
                    })
                    .transpose()?;
                let source = stamp.map(|s| s.file_source()).transpose()?;
                stamps.push(source.filter(|s| s.seq != 0));
            }
        }
        Ok(stamps)
    }
}

/// File rows are keyed by record space, record digest and file version.
/// An optional `:cNNNN` suffix names one 16 MiB plaintext chunk of that file.
/// No part of this key is ever interpreted as a filesystem path.
fn supported_path(path: &str) -> bool {
    let Some(key) = path.strip_prefix(RECORD_FILE_PREFIX) else {
        return false;
    };
    let mut parts = key.split(':');
    let (Some(space), Some(hash), Some(stream), Some(seq)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let chunk = parts.next();
    if parts.next().is_some() {
        return false;
    }
    let chunk_ok = match chunk {
        None => true,
        Some(label) => {
            let Some(digits) = label.strip_prefix('c') else {
                return false;
            };
            digits.len() == 4
                && digits.bytes().all(|b| b.is_ascii_digit())
                && digits.parse::<u32>().is_ok()
        }
    };
    chunk_ok
        && is_canonical_field_key_id(space)
        && hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        && stream.len() == 36
        && stream.parse::<StreamId>().is_ok()
        && seq.len() == 20
        && seq.bytes().all(|b| b.is_ascii_digit())
        && seq.parse::<u64>().is_ok_and(|n| n > 0)
}

fn validate_row(last: &str, path: &str, sealed: &[u8]) -> Result<(), String> {
    if path <= last || !supported_path(path) {
        return Err("snapshot file key is invalid, duplicated or out of order".into());
    }
    if !(MIN_ENVELOPE_SIZE..=MAX_RUN_VALUE_BYTES).contains(&sealed.len())
        || sealed.first() != Some(&ENVELOPE_VERSION)
    {
        return Err("snapshot file has an invalid sealed envelope".into());
    }
    Ok(())
}

/// Before relying exclusively on staged bytes, require a one-to-one
/// correspondence with the files named by records in the same first cut.
pub(super) fn verify_initial(
    snapshot: &DatabaseSnapshot,
    home: &RunHome,
    root: &RunRoot,
    rows: &[(String, super::LiveFileRef)],
) -> Result<bool, String> {
    const MISMATCH: &str = "the first snapshot's files differ from its live records";
    let mut bases = std::collections::BTreeSet::new();
    visit_rows(home, root, None, |path, sealed, _| {
        if snapshot
            .omitted
            .get()
            .is_some_and(|omitted| omitted.contains_key(path))
        {
            return Ok(());
        }
        let base = crate::storage::file_chunks::parse_chunk_path(path)
            .map(|(base, _)| base)
            .unwrap_or(path);
        let i = rows
            .binary_search_by(|(key, _)| key.as_str().cmp(base))
            .map_err(|_| MISMATCH)?;
        let marker = &rows[i].1.marker;
        if crate::storage::file_chunks::is_chunk_path(path) {
            // One sealed chunk row is at most one run value; the whole-file
            // marker size is checked when the chunk map is well-formed.
            if sealed.len() > MAX_RUN_VALUE_BYTES {
                return Err(MISMATCH.into());
            }
        } else if sealed.len() as u64
            != marker.size_bytes + disk_format::versions::ENVELOPE_OVERHEAD
        {
            return Err(MISMATCH.into());
        }
        bases.insert(base.to_owned());
        Ok(())
    })?;
    Ok(bases.len() == rows.len())
}

/// Hold one publication across read budgets. A yielding page may have
/// consumed only tombstones, so resume at the cursor's last examined key.
fn visit_rows(
    home: &RunHome,
    root: &RunRoot,
    snapshot: Option<&DatabaseSnapshot>,
    mut visit: impl FnMut(&str, &[u8], Option<metadata::ReplayStamp>) -> Result<(), String>,
) -> Result<(), String> {
    let mut start = Vec::new();
    let mut last = String::new();
    loop {
        let mut read = home.read_root(root, ReadBudget::new(48 << 20, 4096));
        let mut cursor = read
            .administrative_range(CAS_COLLECTION, &start, &[0xff])
            .map_err(|error| error.to_string())?;
        let page = cursor
            .next_page_yielding(4096, 0, 1)
            .map_err(|error| error.to_string())?;
        let resume = page
            .resume
            .or_else(|| page.records.last().map(|(key, _)| key.clone()));
        for (path, sealed) in &page.records {
            validate_row(&last, path, sealed)?;
            last.clone_from(path);
        }
        let mut stamps = snapshot
            .map(|cut| cut.file_stamps(&page.records))
            .transpose()?
            .unwrap_or_default()
            .into_iter();
        for (path, sealed) in page.records {
            visit(&path, &sealed, stamps.next().flatten())?;
        }
        if page.exhausted {
            return Ok(());
        }
        let Some(next) = resume else {
            return Err("snapshot file cursor stopped without a position".into());
        };
        start = next.into_bytes();
        start.push(0);
    }
}

/// Build only in the private, uninstalled restore directory. The caller
/// verifies each sealed row against the signed snapshot before passing it in.
/// Discard the restore directory on any error.
pub struct FileStoreBuilder {
    home: RunHome,
    key: Zeroizing<[u8; 32]>,
    pending: Vec<HomeMutation>,
    bytes: usize,
    last: String,
    expected: Sha256,
    failed: bool,
}

impl FileStoreBuilder {
    /// Check an attachment key using the same rules as the restore writer.
    pub fn supports_path(path: &str) -> bool {
        supported_path(path)
    }

    /// Create a fresh native file store. Refuse to open or replace an existing store.
    pub fn new(destination: &Path, content_key: &[u8; 32]) -> Result<Self, String> {
        let root = destination.join(CAS_DIR);
        if admit::private_dir_status(destination).map_err(|error| error.to_string())? != Some(true)
            || admit::private_dir_status(&root)
                .map_err(|error| error.to_string())?
                .is_some()
        {
            return Err("restore needs a private destination without a file store".into());
        }
        let key = run_node::cas_key(content_key);
        let home = RunHome::create(&root, &key).map_err(|error| error.to_string())?;
        Ok(Self {
            home,
            key,
            pending: Vec::new(),
            bytes: 0,
            last: String::new(),
            expected: Sha256::new(),
            failed: false,
        })
    }

    /// Insert one sealed attachment, in strictly increasing storage-key order.
    pub fn put(&mut self, path: &str, sealed: &[u8]) -> Result<(), String> {
        if std::mem::replace(&mut self.failed, true) {
            return Err("the snapshot file restore already failed".into());
        }
        validate_row(&self.last, path, sealed)?;
        let size = path.len() + sealed.len();
        if self.pending.len() >= files::BATCH_ROWS || self.bytes + size > files::BATCH_BYTES {
            self.flush()?;
        }
        hash_row(&mut self.expected, path, sealed);
        self.pending.push(HomeMutation::new(
            CAS_COLLECTION,
            path,
            Some(sealed.to_vec()),
        ));
        self.bytes += size;
        path.clone_into(&mut self.last);
        self.failed = false;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), String> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let policy = SpacePolicy::default();
        let space = reserve_space(self.home.path(), &policy, self.bytes as u64)
            .map_err(|error| error.to_string())?;
        self.home
            .commit(std::mem::take(&mut self.pending))
            .map_err(|error| error.to_string())?;
        self.bytes = 0;
        drop(space);
        files::bound_inputs(&self.home).map_err(|error| error.to_string())
    }

    /// Flush, reopen with the file-store key and compare the ordered bytes of
    /// every live row with the exact input before the caller installs this cut.
    pub fn finish(mut self) -> Result<(), String> {
        if self.failed {
            return Err("the snapshot file restore already failed".into());
        }
        self.flush()?;
        let path = self.home.path().to_path_buf();
        laststore::flush_drive(&path).map_err(|error| error.to_string())?;
        drop(self.home);
        let home = RunHome::open(&path, &self.key).map_err(|error| error.to_string())?;
        let mut actual = Sha256::new();
        visit_rows(&home, &home.current_root(), None, |key, sealed, _| {
            hash_row(&mut actual, key, sealed);
            Ok(())
        })?;
        if actual.finalize() != self.expected.finalize() {
            return Err("restored file store differs from the snapshot".into());
        }
        Ok(())
    }
}

fn hash_row(digest: &mut Sha256, path: &str, sealed: &[u8]) {
    for bytes in [path.as_bytes(), sealed] {
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
    }
}
