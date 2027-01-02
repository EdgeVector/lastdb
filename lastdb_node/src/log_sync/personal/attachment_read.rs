//! Resolve one explicitly requested record file. The marker identifies the
//! plaintext. Only an authenticated attachment reference names an upload.

mod chunked_open;
mod export;
mod resume;
pub(crate) use export::ExportStream;

use std::path::PathBuf;

use fold_db::fold_db_core::{file_paths::RecordFileView, FoldDB};
use fold_db::record_value::FileMarker;
use fold_db::schema::types::KeyValue;
use zeroize::Zeroizing;

use super::attachment_index::{self, Position, Row};
use super::{attachment_links, file_store, files, snapshot_state};
use crate::host::databases::{Database, KeySource};
use crate::host::{owned, Host};
use crate::log_sync::{attachment_relay_url, relay::RelayClient};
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
        || view.marker.size_bytes > disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES
        || !view.marker.has_valid_hash()
    {
        return Err(CHANGED.into());
    }

    let stream = export::active(&view.marker);
    let linked = match (&view.linked, &stream) {
        (Some(path), Some(stream)) => {
            if export::verify_linked(path.clone(), view.marker.clone()).await? {
                stream.mark(&view.marker)?;
                Some(Vec::new())
            } else {
                None
            }
        }
        (Some(path), None) => linked_bytes(path.clone(), view.marker.clone()).await?,
        (None, _) => None,
    };
    let owned = if linked.is_none() && allow_bytes {
        if let Some(stream) = &stream {
            export::owned(stream, store, schema, key, &view.marker)
                .await?
                .then(|| (view.marker.clone(), Vec::new()))
        } else {
            store
                .record_file_owned_bytes(schema, key)
                .await
                .map_err(|_| UNAVAILABLE)?
        }
    } else {
        None
    };
    let (plain, path) = if let Some(bytes) = linked {
        (bytes, view.linked.clone())
    } else if !allow_bytes {
        return Ok(None);
    } else if let Some((marker, bytes)) = owned {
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

fn signed_position(view: &RecordFileView) -> Option<Position> {
    view.position.as_ref().map(|stamp| Position {
        signer: stamp.signer.clone(),
        stream: stamp.stream.clone(),
        seq: stamp.seq,
    })
}

/// Single-blob rows seal the whole plaintext; chunked named uploads keep only
/// the sealed transfer-manifest length in `source.bytes`.
fn remote_source_bytes_ok(marker_bytes: u64, marker_sha: &str, row: &Row) -> bool {
    let envelope = files::ENVELOPE_OVERHEAD;
    if marker_bytes
        .checked_add(envelope)
        .is_some_and(|n| n == row.source.bytes)
    {
        return true;
    }
    row.content_sha256.as_deref() == Some(marker_sha)
        && marker_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES
        && (envelope..=attachment_index::MAX_BYTES).contains(&row.source.bytes)
}

async fn referenced_bytes(
    host: &Host,
    database: &Database,
    view: &RecordFileView,
) -> Result<Option<Vec<u8>>, String> {
    let db = &database.id;
    let Some(base) = attachment_relay_url(host).filter(|url| RelayClient::named_files_at(url))
    else {
        return Ok(None);
    };
    let home = host.home.clone();
    let id = db.clone();
    let key = read_key(host, database)?;
    let path = view.path.clone();
    let position = signed_position(view);
    let repaired = view.repaired;
    let marker_bytes = view.marker.size_bytes;
    let marker_sha = view.marker.sha256.clone();
    let (key, local) = tokio::task::spawn_blocking(move || {
        let Some(row) =
            attachment_links::lookup(&home, &id, &key, &path, position.as_ref(), repaired)?
        else {
            return Ok((key, None));
        };
        if row.path != path
            || !remote_source_bytes_ok(marker_bytes, &marker_sha, &row)
            || row.source.bytes > attachment_index::MAX_BYTES
            || !relay_protocol::is_hex64(&row.source.blob_id)
        {
            return Err(UNAVAILABLE.to_owned());
        }
        let cached = cached_bytes(&snapshot_state::dir(&home, &id), &row);
        Ok((key, Some((row, cached))))
    })
    .await
    .map_err(|_| UNAVAILABLE)??;
    let Some((row, bytes, watch)) = (match local {
        Some((row, Some(bytes))) => Some((row, bytes, None)),
        // A different device may still hold an intact original, native
        // file or verified local cache. Never fetch a known missing copy.
        _ if view.marker.missing => return Ok(None),
        // Older homes kept the original path but no local upload reference.
        // Only a linked file whose original failed verification needs this lookup.
        None if view.linked.is_none() => return Ok(None),
        source => fetch_referenced(host, database, &base, db, view, source).await?,
    }) else {
        return Ok(None);
    };
    let id = db.clone();
    let marker = view.marker.clone();
    if chunked_open::is_chunked_transfer(&marker, &row) {
        let Some(base) = attachment_relay_url(host).filter(|url| RelayClient::named_files_at(url))
        else {
            return Err(UNAVAILABLE.into());
        };
        let client = RelayClient::for_host(host, &base).map_err(|_| UNAVAILABLE)?;
        return chunked_open::open_from_manifest(&client, db, &key, &row, &bytes, &marker, watch)
            .await
            .map(Some);
    }
    tokio::task::spawn_blocking(move || {
        attachment_index::open_plain(&id, &key, &row, &bytes, &marker).map(Some)
    })
    .await
    .map_err(|_| UNAVAILABLE)?
}

async fn fetch_referenced(
    host: &Host,
    database: &Database,
    base: &str,
    db: &str,
    view: &RecordFileView,
    source: Option<(Row, Option<Vec<u8>>)>,
) -> Result<
    Option<(
        Row,
        Vec<u8>,
        Option<crate::log_sync::transfer_progress::Watch>,
    )>,
    String,
> {
    if !host.databases.is_serving(database) {
        return Err(CHANGED.into());
    }
    let client = RelayClient::for_host(host, base).map_err(|_| UNAVAILABLE)?;
    let sha = view.marker.sha256.clone();
    let size = source.as_ref().map_or(0, |(row, _)| row.source.bytes);
    let chunked = source
        .as_ref()
        .is_some_and(|(row, _)| chunked_open::is_chunked_transfer(&view.marker, row));
    if chunked {
        return fetch_chunked_manifest(host, database, &client, db, source, &sha, size).await;
    }
    let mut watch = crate::log_sync::transfer_progress::Watch::start(
        &sha,
        lastdb_api::TransferDirection::Down,
        size,
        None,
    );
    let fetched = watch
        .scope(remote_bytes(&client, db, source.map(|(row, _)| row)))
        .await;
    watch.end(fetched.is_ok());
    fetched
        .map(|value| value.map(|(row, bytes)| (row, bytes, None)))
        .map_err(|error| map_fetch_error(host, database, db, error))
}

async fn fetch_chunked_manifest(
    host: &Host,
    database: &Database,
    client: &RelayClient,
    db: &str,
    source: Option<(Row, Option<Vec<u8>>)>,
    sha: &str,
    size: u64,
) -> Result<
    Option<(
        Row,
        Vec<u8>,
        Option<crate::log_sync::transfer_progress::Watch>,
    )>,
    String,
> {
    // One lifecycle starts with the sealed manifest and continues through chunks.
    let mut watch = crate::log_sync::transfer_progress::Watch::start(
        sha,
        lastdb_api::TransferDirection::Down,
        size,
        Some(1),
    );
    let fetched = watch
        .scope(async {
            crate::log_sync::transfer_progress::begin_blob(0);
            let out = remote_bytes(client, db, source.map(|(row, _)| row)).await;
            if out.is_ok() {
                crate::log_sync::transfer_progress::chunk_done();
            }
            out
        })
        .await;
    match fetched {
        Ok(Some((row, bytes))) => Ok(Some((row, bytes, Some(watch)))),
        Ok(None) => {
            watch.end(true);
            Ok(None)
        }
        Err(error) => {
            watch.end(false);
            Err(map_fetch_error(host, database, db, error))
        }
    }
}

fn map_fetch_error(host: &Host, database: &Database, db: &str, error: String) -> String {
    super::note_billing_error(
        host,
        db,
        matches!(database.keys, KeySource::SeedAndId),
        &error,
    );
    if crate::host::cloud_sync::is_payment_refusal(&error) || super::is_retired(&error) {
        super::normalize_error(&error)
    } else {
        UNAVAILABLE.to_owned()
    }
}

/// The upload that the reference of a record file names. A reference whose upload is gone is an
/// error, and a file without a reference is absent.
async fn remote_bytes(
    client: &RelayClient,
    db: &str,
    reference: Option<Row>,
) -> Result<Option<(Row, Vec<u8>)>, String> {
    let Some(row) = reference else {
        return Ok(None);
    };
    client
        .snapshot_object(db, &row.source.blob_id, row.source.bytes)
        .await?
        .map(|bytes| Some((row, bytes)))
        .ok_or_else(|| UNAVAILABLE.to_owned())
}

fn cached_bytes(root: &std::path::Path, row: &Row) -> Option<Vec<u8>> {
    let source = &row.source;
    let name = source.file_name.as_deref()?;
    let path = file_store::find(root, name, &source.blob_id, source.bytes).ok()??;
    disk::read_limited(&path, source.bytes as usize).ok()?
}
