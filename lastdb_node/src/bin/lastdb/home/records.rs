//! Batched record reads and creates for home copy.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use lastdb_api::limits::READS_PER_REQUEST;
use lastdb_api::read::{FileInfo, InlineFileInfo, ReadReply, ReadRequest, ReadResult, Record};
use lastdb_api::route::ReadRoute;
use lastdb_api::write::{FileLink, WriteItem};
use lastdb_api::FieldValues;
use sha2::{Digest as _, Sha256};

use super::catalog::{
    self, create_mutation, read_by_keys, write_mutations, RecordKey, WRITE_BATCH, WRITE_BYTES,
};
use crate::uds_client::describe;

/// One source record ready to create on the target.
pub(super) struct Sourced {
    pub(super) record: FieldValues,
    pub(super) file: Option<FileLink>,
    pub(super) inline: Option<InlineFileInfo>,
}

pub(super) fn read_records(
    socket: &Path,
    schema: &str,
    keys: &[RecordKey],
    files: Option<&Path>,
    database: Option<&str>,
) -> Result<BTreeMap<RecordKey, Sourced>, String> {
    let mut out = BTreeMap::new();
    for chunk in keys.chunks(READS_PER_REQUEST) {
        let items = read_by_keys(socket, schema, chunk, database, None)?;
        let reply = catalog::client(socket)
            .call::<ReadRoute>(&ReadRequest { reads: items })
            .map_err(|error| format!("{schema}: {}", describe(&error)))?;
        let rows = take_records(schema, chunk, reply)?;
        for (key, row) in chunk.iter().zip(rows) {
            let file = match (&row.file, files) {
                (None, _) => None,
                (Some(info), None) => Some(file_link(info, None)?),
                (Some(_), Some(dir)) => {
                    let placed = read_one_with_file(socket, schema, key, database, dir)?;
                    let info = placed.file.as_ref().ok_or_else(|| {
                        format!("{schema} {:?}: the file has no path on the source", key)
                    })?;
                    let path = info
                        .path
                        .clone()
                        .flatten()
                        .ok_or_else(|| {
                            format!("{schema} {:?}: the file has no path on the source", key)
                        })?;
                    Some(file_link(info, Some(path))?)
                }
            };
            out.insert(
                key.clone(),
                Sourced {
                    record: row.record,
                    file,
                    inline: row.inline_file,
                },
            );
        }
    }
    Ok(out)
}

fn read_one_with_file(
    socket: &Path,
    schema: &str,
    key: &RecordKey,
    database: Option<&str>,
    files: &Path,
) -> Result<Record, String> {
    let items = read_by_keys(socket, schema, std::slice::from_ref(key), database, Some(files))?;
    let reply = catalog::client(socket)
        .call::<ReadRoute>(&ReadRequest { reads: items })
        .map_err(|error| format!("{schema}: {}", describe(&error)))?;
    take_records(schema, std::slice::from_ref(key), reply)?
        .into_iter()
        .next()
        .ok_or_else(|| format!("{schema} {:?}: missing record", key))
}

fn take_records(
    schema: &str,
    keys: &[RecordKey],
    reply: ReadReply,
) -> Result<Vec<Record>, String> {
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
                out.push(page.records.into_iter().next().expect("len 1"));
            }
            ReadResult::Error(envelope) => {
                return Err(format!("{schema} {:?}: {}", key, describe(&envelope.error)));
            }
            other => {
                return Err(format!("{schema} {:?}: unexpected read result {other:?}", key));
            }
        }
    }
    Ok(out)
}

fn file_link(info: &FileInfo, path: Option<String>) -> Result<FileLink, String> {
    let path = path.or_else(|| info.path.clone().flatten());
    Ok(FileLink {
        path: path.unwrap_or_default(),
        name: info.name.clone().filter(|name| !name.is_empty()),
        media_type: info.media_type.clone().filter(|media| !media.is_empty()),
    })
}

pub(super) fn write_all(
    socket: &Path,
    schema: &str,
    rows: &BTreeMap<RecordKey, Sourced>,
    database: Option<&str>,
    _skip_inline: bool,
) -> Result<(), String> {
    let stage = stage_dir()?;
    let mut batch: Vec<WriteItem> = Vec::new();
    let mut size = 0usize;
    for (index, (key, sourced)) in rows.iter().enumerate() {
        let inline = match &sourced.inline {
            Some(inline) => Some(stage_inline(&stage, index, inline, schema, key)?),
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
        let item = create_mutation(
            schema,
            key,
            sourced.record.clone(),
            database,
            file,
            inline,
        );
        let cost = serde_json::to_vec(&item)
            .map(|bytes| bytes.len())
            .unwrap_or(0);
        if !batch.is_empty() && (batch.len() >= WRITE_BATCH || size + cost > WRITE_BYTES) {
            write_mutations(socket, std::mem::take(&mut batch))?;
            size = 0;
        }
        batch.push(item);
        size += cost;
    }
    write_mutations(socket, batch)?;
    let _ = std::fs::remove_dir_all(&stage);
    Ok(())
}

fn stage_dir() -> Result<PathBuf, String> {
    let path = std::env::temp_dir().join(format!(
        "lastdb-home-copy-inline-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&path).map_err(|error| format!("stage inline files: {error}"))?;
    Ok(path)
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
        .map_err(|error| format!("{schema} {:?}: inline file data: {error}", key))?;
    let digest = format!("{:x}", Sha256::digest(&raw));
    if raw.len() as u64 != inline.size || digest != inline.sha256 {
        return Err(format!(
            "{schema} {:?}: inline file data differs from its marker",
            key
        ));
    }
    let path = stage.join(format!("inline-{index}.bin"));
    std::fs::write(&path, &raw)
        .map_err(|error| format!("{schema} {:?}: write staged inline: {error}", key))?;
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
                && a.sha256 == b.sha256
                && a.data == b.data
        }
        _ => false,
    }
}

pub(super) fn has_file(sourced: &Sourced) -> bool {
    sourced.file.is_some()
}
