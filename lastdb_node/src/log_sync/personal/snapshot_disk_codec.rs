//! Exhaustive codecs mapping runtime snapshot/catch-up domain structs to and from
//! canonical `disk_format::dto_sync` persisted DTOs.

use disk_format::dto_sync::{
    SnapshotFileEntryFile, SnapshotLastFile, SnapshotManifestFile, SnapshotThroughFile,
};
use mutation_log::{EntryId, NodeKey, SnapshotThrough, StreamId};

use super::snapshot_manifest::{FileEntry, Manifest};
use super::snapshot_state::Last;

pub(super) fn through_from_disk(file: SnapshotThroughFile) -> Result<SnapshotThrough, String> {
    let SnapshotThroughFile {
        signer,
        stream,
        seq,
        entry_id,
        time,
    } = file;
    let signer = signer
        .map(|hex| NodeKey::from_hex(&hex).map_err(|_| "invalid signer".to_owned()))
        .transpose()?;
    let stream = StreamId::from_hex(&stream).map_err(|_| "invalid stream".to_owned())?;
    let entry_id = EntryId::from_hex(&entry_id).map_err(|_| "invalid entry id".to_owned())?;
    Ok(SnapshotThrough::from_parts(
        signer, stream, seq, entry_id, time,
    ))
}

pub(super) fn manifest_from_disk(file: SnapshotManifestFile) -> Manifest {
    let SnapshotManifestFile {
        version,
        upload_id,
        files,
    } = file;
    Manifest {
        version,
        upload_id,
        files: files
            .into_iter()
            .map(
                |SnapshotFileEntryFile {
                     path,
                     bytes,
                     blob_id,
                 }| FileEntry {
                    path,
                    bytes,
                    blob_id,
                },
            )
            .collect(),
    }
}

pub(super) fn last_from_disk(file: SnapshotLastFile) -> Result<Last, String> {
    let SnapshotLastFile {
        seq,
        relay,
        through,
        manifest,
        report,
    } = file;
    Ok(Last {
        seq,
        relay,
        through: through
            .into_iter()
            .map(through_from_disk)
            .collect::<Result<Vec<_>, _>>()?,
        manifest: manifest_from_disk(manifest),
        report,
    })
}
