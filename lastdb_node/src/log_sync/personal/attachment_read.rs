//! Resolve one explicitly requested record file. The marker identifies the
//! plaintext. Only an authenticated attachment reference names an upload.

use std::path::PathBuf;

use fold_db::fold_db_core::{file_paths::RecordFileView, FoldDB};
use fold_db::record_value::FileMarker;
use fold_db::schema::types::KeyValue;
use zeroize::Zeroizing;

use super::attachment_index::{self, Position, Row};
use super::{attachment_links, file_store, files, snapshot_state};
use crate::host::databases::{Database, KeySource};
use crate::host::{owned, Host};
use crate::log_sync::{database_relay_url_by_id, relay::RelayClient};
use crate::profile::private_fs as disk;

const CHANGED: &str = "the record file changed during the read";
const UNAVAILABLE: &str = "the record file could not be read";

/// A linked original can be returned in place. Every other result is
/// plaintext for the existing caller-authorized export or in-memory read.
pub(crate) type Attachment = (FileMarker, Vec<u8>, Option<PathBuf>);

pub(crate) async fn read_attachment(
    host: &Host,
    database_id: &str,
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
    expected: Option<&FileMarker>,
    allow_bytes: bool,
) -> Result<Option<Attachment>, String> {
    let Some(Ok(database)) = host.databases.find(database_id) else {
        return Err(UNAVAILABLE.into());
    };
    if !std::ptr::eq(database.store.as_ref(), store) {
        return Err(CHANGED.into());
    }
    let Some(view) = store
        .record_file_view(schema, key)
        .await
        .map_err(|_| UNAVAILABLE)?
    else {
        if expected.is_some() {
            return Err(CHANGED.into());
        }
        return Ok(None);
    };
    if expected.is_some_and(|marker| marker != &view.marker)
        || view.marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES
        || !view.marker.has_valid_hash()
    {
        return Err(CHANGED.into());
    }

    let linked = match &view.linked {
        Some(path) => linked_bytes(path.clone(), view.marker.clone()).await?,
        None => None,
    };
    let (plain, path) = if let Some(bytes) = linked {
        (bytes, view.linked.clone())
    } else if !allow_bytes {
        return Ok(None);
    } else if let Some((marker, bytes)) = store
        .record_file_owned_bytes(schema, key)
        .await
        .map_err(|_| UNAVAILABLE)?
    {
        if marker != view.marker {
            return Err(CHANGED.into());
        }
        (bytes, None)
    } else {
        let Some(bytes) = referenced_bytes(host, &database, &view).await? else {
            return Ok(None);
        };
        (bytes, None)
    };

    // Recheck the active store and the file version after asynchronous I/O.
    let current = store
        .record_file_view(schema, key)
        .await
        .map_err(|_| UNAVAILABLE)?;
    if current.as_ref() != Some(&view) || !host.databases.is_serving(&database) {
        return Err(CHANGED.into());
    }
    Ok(Some((view.marker, plain, path)))
}

async fn linked_bytes(path: PathBuf, marker: FileMarker) -> Result<Option<Vec<u8>>, String> {
    tokio::task::spawn_blocking(move || {
        // The original may have changed since it was linked, even at the
        // same size. Never write the recovered copy back over that path.
        if std::fs::canonicalize(&path).ok().as_ref() != Some(&path) {
            return None;
        }
        let bytes = disk::read_file_limited(&path, marker.size_bytes as usize, false).ok()??;
        files::is_file_of(&bytes, &marker).then_some(bytes)
    })
    .await
    .map_err(|_| UNAVAILABLE.into())
}

fn read_key(host: &Host, database: &Database) -> Result<Zeroizing<[u8; 32]>, String> {
    match &database.keys {
        KeySource::SeedAndId => {
            let seed = Zeroizing::new(host.keypair.secret_key_bytes());
            owned::content_encryption_key(&seed, &database.id)
        }
        KeySource::Link { key, .. } => Ok(key.clone()),
    }
}

async fn referenced_bytes(
    host: &Host,
    database: &Database,
    view: &RecordFileView,
) -> Result<Option<Vec<u8>>, String> {
    let db = &database.id;
    let Some(base) =
        database_relay_url_by_id(host, db).filter(|url| RelayClient::named_files_at(url))
    else {
        return Ok(None);
    };
    let home = host.home.clone();
    let id = db.clone();
    let key = read_key(host, database)?;
    let path = view.path.clone();
    let position = view.position.as_ref().map(|stamp| Position {
        signer: stamp.signer.clone(),
        stream: stamp.stream.clone(),
        seq: stamp.seq,
    });
    let expected = view.marker.size_bytes + files::ENVELOPE_OVERHEAD;
    let local = tokio::task::spawn_blocking(move || {
        let Some(row) = attachment_links::lookup(&home, &id, &key, &path, position.as_ref())?
        else {
            return Ok(None);
        };
        if row.path != path
            || row.source.bytes != expected
            || row.source.bytes > attachment_index::MAX_BYTES
            || !relay_protocol::is_hex64(&row.source.blob_id)
        {
            return Err(UNAVAILABLE.to_owned());
        }
        let cached = cached_bytes(snapshot_state::dir(&home, &id), &row);
        Ok(Some((row, key, cached)))
    })
    .await
    .map_err(|_| UNAVAILABLE)??;
    let Some((row, key, cached)) = local else {
        return Ok(None);
    };
    let bytes = if let Some(bytes) = cached {
        bytes
    } else {
        if !host.databases.is_serving(database) {
            return Err(CHANGED.into());
        }
        let client = RelayClient::for_host(host, &base).map_err(|_| UNAVAILABLE)?;
        client
            .blob_get_bytes(db, &row.source.blob_id, row.source.bytes)
            .await
            .map_err(|error| {
                if crate::host::cloud_sync::is_payment_refusal(&error) || super::is_retired(&error)
                {
                    super::normalize_error(&error)
                } else {
                    UNAVAILABLE.to_owned()
                }
            })?
    };
    let id = db.clone();
    let marker = view.marker.clone();
    tokio::task::spawn_blocking(move || {
        attachment_index::open_plain(&id, &key, &row, &bytes, &marker).map(Some)
    })
    .await
    .map_err(|_| UNAVAILABLE)?
}

fn cached_bytes(root: PathBuf, row: &Row) -> Option<Vec<u8>> {
    let source = &row.source;
    let name = source.file_name.as_deref()?;
    let path = file_store::find(&root, name, &source.blob_id, source.bytes).ok()??;
    disk::read_limited(&path, source.bytes as usize).ok()?
}
