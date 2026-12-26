//! Where a record's file is on this device and the bytes of any inline file,
//! for one `/app/v6/read` reply.
//!
//! Reporting `local` does not create a file. Asking for `path` writes a file
//! only after verifying the bytes, into the calling app's data folder or
//! into the folder the owner named with `file_dir`. An `inline_file` is fetched
//! along with the record as standard base64 `data` and is not written to disk.

use std::path::Path;

use fold_db::fold_db_core::query::RecordMetadata;
use fold_db::record_value::FileMarker;
use fold_db::schema::types::KeyValue;
use lastdb_api::{FileInfo, InlineFileInfo, Record};

use super::super::app_data;
use super::super::calling_app::active_app;
use super::super::reply::HostError;
use super::super::schema_routes::resolve_schema_name;
use crate::host::Host;

struct Folders<'a> {
    app: Option<&'a Path>,
    owner: Option<&'a Path>,
    with_paths: bool,
}

/// Fill the file and inline file of each record. `metadata` holds each record's
/// stored metadata, in the order of `records`.
pub(super) async fn attach(
    host: &Host,
    schema: &str,
    records: &mut [Record],
    metadata: &[Option<RecordMetadata>],
    with_paths: bool,
    owner_dir: Option<&Path>,
) -> Result<(), HostError> {
    if metadata.len() != records.len() {
        return Err(HostError::internal("read page is incomplete"));
    }
    let canonical = resolve_schema_name(host, schema)?.unwrap_or_else(|| schema.to_owned());
    let data = active_app().and_then(|app| app.data_dir.clone());
    let folders = Folders {
        app: data.as_deref(),
        owner: owner_dir,
        with_paths,
    };
    for (meta, record) in metadata.iter().zip(records.iter_mut()) {
        let key = KeyValue::new(record.key.hash.clone(), record.key.range.clone());
        if let Some(file) = record.file.as_mut() {
            let marker = meta
                .as_ref()
                .and_then(|m| m.file.as_ref())
                .ok_or_else(|| HostError::internal("record file marker is missing"))?;
            place_one(host, &canonical, &folders, &key, marker, file).await?;
        }
        if let Some(inline) = record.inline_file.as_mut() {
            attach_inline(host, &canonical, &key, inline).await?;
        }
    }
    Ok(())
}

async fn attach_inline(
    host: &Host,
    schema: &str,
    key: &KeyValue,
    inline: &mut InlineFileInfo,
) -> Result<(), HostError> {
    let Some(file) = host.records()?.record_inline_file(schema, key).await? else {
        return Err(HostError::internal("inline file is missing for record"));
    };
    if file.marker.sha256 != inline.blob_id || file.marker.size_bytes != inline.size {
        return Err(HostError::internal(
            "inline file differs from its record marker",
        ));
    }
    inline.data = file.data;
    Ok(())
}

async fn place_one(
    host: &Host,
    schema: &str,
    folders: &Folders<'_>,
    key: &KeyValue,
    expected: &FileMarker,
    file: &mut FileInfo,
) -> Result<(), HostError> {
    let store = host.records()?;
    let local = store.record_file_local_path(schema, key).await?;
    if !folders.with_paths && !expected.missing {
        if let Some(link) = &local {
            if link.intact {
                set_here(file, &link.path, false);
            }
            return Ok(());
        }
    }
    let size = file.size;
    if let Some(dir) = folders.owner {
        super::owner_file::confirm(dir)?;
    }
    if let Some(path) = already(folders, &host.home, &expected.sha256, size) {
        set_here(file, &path, folders.with_paths);
        return Ok(());
    }
    if !folders.with_paths {
        return Ok(());
    }
    let stream = crate::log_sync::ExportStream::new(&host.home);
    let read = stream
        .scope(crate::log_sync::read_attachment(
            host,
            &host.active_database_id(),
            &store,
            schema,
            key,
            Some(expected),
            folders.with_paths && (folders.app.is_some() || folders.owner.is_some()),
        ))
        .await
        .map_err(HostError::internal)?;
    let Some((marker, bytes, linked)) = read else {
        if local.is_some() && !expected.missing {
            return Err(HostError::new(
                lastdb_api::ErrorCode::NotFound,
                "the linked file is missing or changed",
            ));
        }
        file.path = folders.with_paths.then_some(None);
        return Ok(());
    };
    let streamed = stream.matches(&marker, size);
    if &marker != expected || !(streamed || bytes_match(&marker, &bytes, size)) {
        return Err(HostError::internal("record file differs from its marker"));
    }
    if let Some(path) = linked {
        set_here(file, &path, folders.with_paths);
        return Ok(());
    }
    check_destination(folders, &marker, local)?;
    let content = if streamed {
        app_data::ExportContent::Stream(
            stream.reader().map_err(HostError::internal)?,
            marker.size_bytes,
        )
    } else {
        app_data::ExportContent::Bytes(&bytes)
    };
    match write_held(folders, &host.home, &marker.sha256, content)? {
        Some(path) => set_here(file, &path, true),
        None => file.path = Some(None),
    }
    Ok(())
}

fn check_destination(
    folders: &Folders<'_>,
    marker: &FileMarker,
    local: Option<fold_db::fold_db_core::file_paths::LocalRecordFile>,
) -> Result<(), HostError> {
    if let Some(dir) = folders.owner {
        super::owner_file::confirm(dir)?;
        if std::fs::canonicalize(dir).ok().as_deref() != Some(dir) {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "the export folder changed",
            ));
        }
    }
    if let Some(link) = local {
        let dest = folders
            .owner
            .map(|dir| dir.join(&marker.sha256))
            .or_else(|| {
                folders
                    .app
                    .map(|app| app.join("files").join(&marker.sha256))
            });
        // A missing or changed original must never become a write target.
        // Refuse aliases and occupied destinations too. A matching existing
        // export was already accepted above.
        if dest.is_some_and(|path| {
            path == link.path || !matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        }) {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "choose a different export folder to preserve the linked file",
            ));
        }
    }
    Ok(())
}

fn already(
    folders: &Folders<'_>,
    home: &Path,
    hash: &str,
    size: u64,
) -> Option<std::path::PathBuf> {
    match folders.owner {
        Some(dir) => app_data::existing_named(dir, hash, size),
        None => folders
            .app
            .and_then(|data| app_data::existing_export(data, home, hash, size)),
    }
}

fn write_held(
    folders: &Folders<'_>,
    home: &Path,
    hash: &str,
    bytes: app_data::ExportContent<'_>,
) -> Result<Option<std::path::PathBuf>, HostError> {
    match folders.owner {
        Some(dir) => app_data::write_named(dir, hash, bytes).map(Some),
        None => match folders.app {
            Some(data) => app_data::write_export(data, home, hash, bytes).map(Some),
            None => Ok(None),
        },
    }
}

fn bytes_match(marker: &FileMarker, bytes: &[u8], size: u64) -> bool {
    bytes.len() as u64 == size
        && marker.size_bytes == size
        && marker.has_valid_hash()
        && fold_db::hex::sha256_hex(bytes) == marker.sha256
}

fn set_here(file: &mut FileInfo, path: &Path, with_paths: bool) {
    let text = path.to_string_lossy().into_owned();
    if with_paths {
        file.path = Some(Some(text.clone()));
    }
    file.local = Some(text);
}
