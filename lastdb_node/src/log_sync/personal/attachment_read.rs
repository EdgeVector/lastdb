//! Resolve one explicitly requested record file. The marker identifies the
//! plaintext. Only an authenticated attachment reference names an upload.

mod chunked_open;
mod export;
mod resume;
pub(crate) use export::ExportStream;

use std::path::PathBuf;
use std::sync::Arc;

use fold_db::fold_db_core::{file_paths::RecordFileView, FoldDB};
use fold_db::record_value::FileMarker;
use fold_db::schema::types::KeyValue;
use zeroize::Zeroizing;

use super::attachment_index::{self, Position, Row};
use super::{
    attachment_links, database::held_creation, file_store, files, snapshot_entry, snapshot_state,
    sweep_view, Ctx, SyncDatabase,
};
use crate::host::databases::{Database, KeySource};
use crate::host::{owned, Host};
use crate::log_sync::{database_attachment_relay_url, relay::RelayClient};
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
    let Some(base) =
        database_attachment_relay_url(host, db).filter(|url| RelayClient::named_files_at(url))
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
    let Some((row, bytes)) = (match local {
        Some((row, Some(bytes))) => Some((row, bytes)),
        // A different device may still hold an intact original, native
        // file or verified local cache. Never fetch a known missing copy.
        _ if view.marker.missing => return Ok(None),
        // Older homes kept the original path but no local upload reference.
        // Only a linked file whose original failed verification needs this lookup.
        None if view.linked.is_none() => return Ok(None),
        source => {
            if !host.databases.is_serving(database) {
                return Err(CHANGED.into());
            }
            let client = RelayClient::for_host(host, &base).map_err(|_| UNAVAILABLE)?;
            remote_bytes(host, database, &client, view, source.map(|(row, _)| row))
                .await
                .map_err(|error| {
                    super::note_billing_error(
                        host,
                        db,
                        matches!(database.keys, KeySource::SeedAndId),
                        &error,
                    );
                    if crate::host::cloud_sync::is_payment_refusal(&error)
                        || super::is_retired(&error)
                    {
                        super::normalize_error(&error)
                    } else {
                        UNAVAILABLE.to_owned()
                    }
                })?
        }
    }) else {
        return Ok(None);
    };
    let id = db.clone();
    let marker = view.marker.clone();
    if chunked_open::is_chunked_transfer(&marker, &row) {
        let Some(base) =
            database_attachment_relay_url(host, db).filter(|url| RelayClient::named_files_at(url))
        else {
            return Err(UNAVAILABLE.into());
        };
        let client = RelayClient::for_host(host, &base).map_err(|_| UNAVAILABLE)?;
        return chunked_open::open_from_manifest(&client, db, &key, &row, &bytes, &marker)
            .await
            .map(Some);
    }
    tokio::task::spawn_blocking(move || {
        attachment_index::open_plain(&id, &key, &row, &bytes, &marker).map(Some)
    })
    .await
    .map_err(|_| UNAVAILABLE)?
}

/// Resolve a missing linked reference or a confirmed missing upload against
/// the latest signed snapshot. Never substitute on transport or integrity errors.
async fn remote_bytes(
    host: &Host,
    database: &Database,
    client: &RelayClient,
    view: &RecordFileView,
    previous: Option<Row>,
) -> Result<Option<(Row, Vec<u8>)>, String> {
    let db = &database.id;
    // Missing coverage of an older link retains the app's NotFound result.
    // A confirmed upload that disappeared is still an error.
    let absent = if previous.is_some() {
        Err(UNAVAILABLE.to_owned())
    } else {
        Ok(None)
    };
    let previous = if let Some(row) = previous {
        if let Some(bytes) = client
            .snapshot_object(db, &row.source.blob_id, row.source.bytes)
            .await?
        {
            return Ok(Some((row, bytes)));
        }
        Some(row)
    } else {
        None
    };
    let Some(creation) = held_creation(host, database).await? else {
        return absent;
    };
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, database, creation)?),
    };
    let streams = client.authoritative_streams(db).await?;
    let Some((_, snapshot)) = snapshot_entry::snapshot_head(&ctx, client, &streams).await? else {
        return absent;
    };
    let position = signed_position(view);
    let expected = position
        .as_ref()
        .or_else(|| previous.as_ref().and_then(|r| r.source.position.as_ref()));
    if expected.is_some_and(|pos| {
        !snapshot.through.iter().any(|at| {
            let id = at.stream_id(ctx.owner_key());
            id.signer.to_hex() == pos.signer
                && id.stream.to_hex() == pos.stream
                && at.seq >= pos.seq
        })
    }) {
        return absent;
    }
    let list = sweep_view::manifest_of(&ctx, client, &snapshot).await?;
    if list.version != attachment_index::VERSION {
        return absent;
    }
    let rows = attachment_index::read(client, db, ctx.sealer.content_key(), &list).await?;
    // The final stream and counter in a native file path are local to its
    // writer. Only the record space and canonical record digest are portable.
    let address = record_address(&view.path).ok_or(UNAVAILABLE)?;
    let mut candidates = rows
        .into_iter()
        .filter(|r| record_address(&r.path) == Some(address));
    let Some(replacement) = candidates.next() else {
        return absent;
    };
    // Older snapshots deduplicated equal content across log positions. Only
    // an exact native path in that legacy index can use another position.
    let exact = replacement.path == view.path;
    let legacy = exact && attachment_links::legacy(&replacement);
    if candidates.next().is_some()
        || (position.is_none() && !exact)
        || replacement
            .source
            .position
            .as_ref()
            .is_some_and(|p| Some(p) != expected && !legacy)
        || previous
            .as_ref()
            .is_some_and(|row| replacement.source.blob_id == row.source.blob_id)
        || replacement.source.bytes != view.marker.size_bytes + files::ENVELOPE_OVERHEAD
        || replacement
            .content_sha256
            .as_ref()
            .is_some_and(|s| *s != view.marker.sha256)
        || !host.databases.is_serving(database)
    {
        return Err(UNAVAILABLE.into());
    }
    // Keep the installed generation intact. The caller opens the replacement
    // with this record's marker and rechecks the current file version.
    let bytes = client
        .blob_get_bytes(db, &replacement.source.blob_id, replacement.source.bytes)
        .await?;
    Ok(Some((replacement, bytes)))
}

fn record_address(path: &str) -> Option<&str> {
    Some(path.rsplit_once(':')?.0.rsplit_once(':')?.0)
}

fn cached_bytes(root: &std::path::Path, row: &Row) -> Option<Vec<u8>> {
    let source = &row.source;
    let name = source.file_name.as_deref()?;
    let path = file_store::find(root, name, &source.blob_id, source.bytes).ok()??;
    disk::read_limited(&path, source.bytes as usize).ok()?
}
