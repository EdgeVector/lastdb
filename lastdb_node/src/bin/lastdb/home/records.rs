//! Batched record reads and creates for home copy.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use lastdb_api::limits::READS_PER_REQUEST;
use lastdb_api::read::{FileInfo, InlineFileInfo, ReadReply, ReadRequest, ReadResult, Record};
use lastdb_api::write::{FileLink, WriteItem};
use lastdb_api::FieldValues;
use sha2::{Digest as _, Sha256};

use super::catalog::{
    create_mutation, read_by_keys, record_key, write_mutations, Endpoint, RecordKey, WRITE_BATCH,
    WRITE_BYTES,
};
use crate::uds_client::describe;

/// One source record ready to create on the target.
pub(super) struct Sourced {
    pub(super) record: FieldValues,
    revision: String,
    pub(super) file: Option<FileLink>,
    pub(super) inline: Option<InlineFileInfo>,
}

pub(super) fn read_records(
    socket: &Endpoint,
    schema: &str,
    keys: &[RecordKey],
    files: Option<&Path>,
    database: Option<&str>,
) -> Result<BTreeMap<RecordKey, Sourced>, String> {
    let mut out = BTreeMap::new();
    for chunk in keys.chunks(READS_PER_REQUEST) {
        let rows = read_batch(socket, schema, chunk, database, None)?;
        for (key, row) in chunk.iter().zip(rows) {
            out.insert(
                key.clone(),
                Sourced {
                    revision: row.revision,
                    record: row.record,
                    file: row.file.as_ref().map(file_link),
                    inline: row.inline_file,
                },
            );
        }
    }
    if let Some(dir) = files {
        for chunk in file_keys(&out).chunks(FILE_BATCH) {
            for (key, row) in
                chunk
                    .iter()
                    .zip(read_batch(socket, schema, chunk, database, Some(dir))?)
            {
                let placed = placed_file(schema, key, &out[key], &row)?;
                out.get_mut(key).expect("key from the same map").file = Some(file_link(placed));
            }
        }
    }
    Ok(out)
}

// Bound temporary exports even if each file is at the limit of 32 MiB.
const FILE_BATCH: usize = 4;

fn file_keys(rows: &BTreeMap<RecordKey, Sourced>) -> Vec<RecordKey> {
    rows.iter()
        .filter(|(_, row)| has_file(row))
        .map(|(key, _)| key.clone())
        .collect()
}

fn read_batch(
    socket: &Endpoint,
    schema: &str,
    keys: &[RecordKey],
    database: Option<&str>,
    files: Option<&Path>,
) -> Result<Vec<Record>, String> {
    let items = read_by_keys(socket, schema, keys, database, files)?;
    let reply = super::previous_read::read(socket, &ReadRequest { reads: items })
        .map_err(|error| format!("{schema}: {}", describe(&error)))?;
    take_records(schema, keys, reply)
}

fn placed_file<'a>(
    schema: &str,
    key: &RecordKey,
    expected: &Sourced,
    record: &'a Record,
) -> Result<&'a FileInfo, String> {
    if expected.revision != record.revision {
        return Err(format!("{schema} {key:?}: record changed during file read"));
    }
    record
        .file
        .as_ref()
        .filter(|file| {
            file.path
                .as_ref()
                .and_then(Option::as_deref)
                .is_some_and(|p| !p.is_empty())
        })
        .ok_or_else(|| format!("{schema} {key:?}: the file has no local path"))
}

/// Fetch each side into a separate private directory. A node may instead return
/// an existing local reference. Never unlink that path, even on an error.
pub(super) fn file_digests(
    socket: &Endpoint,
    schema: &str,
    database: Option<&str>,
    records: &BTreeMap<RecordKey, Sourced>,
) -> Result<BTreeMap<RecordKey, [u8; 32]>, String> {
    let mut hashes = BTreeMap::new();
    for chunk in file_keys(records).chunks(FILE_BATCH) {
        let stage = Stage::new()?;
        let rows = read_batch(socket, schema, chunk, database, Some(&stage.0))?;
        for (key, row) in chunk.iter().zip(rows) {
            let info = placed_file(schema, key, &records[key], &row)?;
            let path = info
                .path
                .as_ref()
                .and_then(Option::as_deref)
                .expect("placed file");
            let digest = hash_file(Path::new(path), info.size)
                .map_err(|err| format!("{schema} {key:?}: verify file: {err}"))?;
            hashes.insert(key.clone(), digest);
        }
    }
    Ok(hashes)
}

fn hash_file(path: &Path, size: u64) -> std::io::Result<[u8; 32]> {
    use std::io::{Error, ErrorKind, Read as _};
    let file = std::fs::File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() != size {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "file differs from its marker",
        ));
    }
    let mut hasher = Sha256::new();
    let mut reader = file.take(size.saturating_add(1));
    if std::io::copy(&mut reader, &mut hasher)? != size {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "file size changed during read",
        ));
    }
    Ok(hasher.finalize().into())
}

fn take_records(schema: &str, keys: &[RecordKey], reply: ReadReply) -> Result<Vec<Record>, String> {
    if reply.results.len() != keys.len() {
        return Err(format!(
            "{schema}: read returned {} results for {} keys",
            reply.results.len(),
            keys.len()
        ));
    }
    let mut out = Vec::with_capacity(keys.len());
    for (key, result) in keys.iter().zip(reply.results) {
        match result {
            ReadResult::Records(page) if page.records.len() == 1 => {
                let row = page.records.into_iter().next().expect("len 1");
                if &record_key(&row.key) != key {
                    return Err(format!("{schema} {key:?}: received the wrong record"));
                }
                out.push(row);
            }
            ReadResult::Error(envelope) => {
                return Err(format!("{schema} {key:?}: {}", describe(&envelope.error)));
            }
            other => {
                return Err(format!(
                    "{schema} {key:?}: unexpected read result {other:?}"
                ));
            }
        }
    }
    Ok(out)
}

fn file_link(info: &FileInfo) -> FileLink {
    FileLink {
        path: info.path.clone().flatten().unwrap_or_default(),
        name: info.name.clone().filter(|name| !name.is_empty()),
        media_type: info.media_type.clone().filter(|media| !media.is_empty()),
    }
}

pub(super) fn write_all(
    socket: &Endpoint,
    schema: &str,
    rows: &BTreeMap<RecordKey, Sourced>,
    database: Option<&str>,
    _skip_inline: bool,
) -> Result<(), String> {
    let stage = Stage::new()?;
    let mut batch: Vec<WriteItem> = Vec::new();
    let mut size = 0usize;
    for (index, (key, sourced)) in rows.iter().enumerate() {
        let inline = match &sourced.inline {
            Some(inline) => Some(stage_inline(&stage.0, index, inline, schema, key)?),
            None => None,
        };
        let file = sourced.file.as_ref().and_then(|link| {
            if link.path.is_empty() {
                None
            } else {
                Some(FileLink {
                    path: link.path.clone(),
                    name: link.name.clone(),
                    media_type: link.media_type.clone(),
                })
            }
        });
        let item = create_mutation(schema, key, sourced.record.clone(), file, inline);
        let cost = serde_json::to_vec(&item).map_or(0, |bytes| bytes.len());
        if !batch.is_empty() && (batch.len() >= WRITE_BATCH || size + cost > WRITE_BYTES) {
            write_mutations(socket, database, std::mem::take(&mut batch))?;
            size = 0;
        }
        batch.push(item);
        size += cost;
    }
    write_mutations(socket, database, batch)?;
    Ok(())
}

struct Stage(PathBuf);

impl Stage {
    fn new() -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("lastdb-home-copy-{}", uuid::Uuid::new_v4()));
        let mut dir = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            dir.mode(0o700);
        }
        dir.create(&path)
            .map_err(|error| format!("stage files: {error}"))?;
        Ok(Self(path))
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "cannot remove temporary files in {}: {error}",
                self.0.display()
            );
        }
    }
}

fn stage_inline(
    stage: &Path,
    index: usize,
    inline: &InlineFileInfo,
    schema: &str,
    key: &RecordKey,
) -> Result<FileLink, String> {
    let raw = STANDARD
        .decode(inline.data.as_bytes())
        .map_err(|error| format!("{schema} {key:?}: inline file data: {error}"))?;
    let digest = format!("{:x}", Sha256::digest(&raw));
    if raw.len() as u64 != inline.size || digest != inline.blob_id {
        return Err(format!(
            "{schema} {key:?}: inline file data differs from its marker"
        ));
    }
    let path = stage.join(format!("inline-{index}.bin"));
    std::fs::write(&path, &raw)
        .map_err(|error| format!("{schema} {key:?}: write staged inline: {error}"))?;
    Ok(FileLink {
        path: path.display().to_string(),
        name: inline.name.clone(),
        media_type: inline.media_type.clone(),
    })
}

pub(super) fn inline_matches(a: Option<&InlineFileInfo>, b: Option<&InlineFileInfo>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.name == b.name
                && a.media_type == b.media_type
                && a.size == b.size
                && a.blob_id == b.blob_id
                && a.data == b.data
        }
        _ => false,
    }
}

pub(super) fn has_file(sourced: &Sourced) -> bool {
    sourced.file.is_some()
}
