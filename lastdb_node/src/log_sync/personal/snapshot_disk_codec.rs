//! Exhaustive codecs mapping runtime snapshot/catch-up domain structs to and from
//! canonical `disk_format::dto_sync` persisted DTOs.

use disk_format::dto_sync::{
    SnapshotBaseFile, SnapshotFileEntryFile, SnapshotLastFile, SnapshotManifestFile,
    SnapshotThroughFile,
};
use mutation_log::{EntryId, NodeKey, SnapshotThrough, StreamId};

use super::snapshot_manifest::{FileEntry, Manifest};
use super::snapshot_restore::SnapshotBase;
use super::snapshot_state::Last;

pub(super) fn through_to_disk(position: &SnapshotThrough) -> SnapshotThroughFile {
    SnapshotThroughFile {
        signer: position.signer().as_ref().map(NodeKey::to_hex),
        stream: position.stream().to_hex(),
        seq: position.seq,
        entry_id: position.entry_id.to_hex(),
        time: position.time,
    }
}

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

pub(super) fn manifest_to_disk(manifest: &Manifest) -> SnapshotManifestFile {
    let Manifest {
        version,
        upload_id,
        files,
    } = manifest;
    SnapshotManifestFile {
        version: *version,
        upload_id: upload_id.clone(),
        files: files
            .iter()
            .map(
                |FileEntry {
                     path,
                     bytes,
                     blob_id,
                 }| SnapshotFileEntryFile {
                    path: path.clone(),
                    bytes: *bytes,
                    blob_id: blob_id.clone(),
                },
            )
            .collect(),
    }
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

pub(super) fn last_to_disk(last: &Last) -> SnapshotLastFile {
    let Last {
        seq,
        relay,
        through,
        manifest,
        report,
    } = last;
    SnapshotLastFile {
        seq: *seq,
        relay: relay.clone(),
        through: through.iter().map(through_to_disk).collect(),
        manifest: manifest_to_disk(manifest),
        report: report.clone(),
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

pub(super) fn base_to_disk(base: &SnapshotBase) -> SnapshotBaseFile {
    let SnapshotBase {
        seq,
        files,
        bytes,
        download_ms,
        owner,
        creation_entry_id,
        through,
        taken_at_ms,
        manifest_blob_id,
        relay,
    } = base;
    SnapshotBaseFile {
        seq: *seq,
        files: *files,
        bytes: *bytes,
        download_ms: *download_ms,
        owner: owner.to_hex(),
        creation_entry_id: creation_entry_id.clone(),
        through: through.iter().map(through_to_disk).collect(),
        taken_at_ms: *taken_at_ms,
        manifest_blob_id: manifest_blob_id.clone(),
        relay: relay.clone(),
    }
}

pub(super) fn base_from_disk(file: SnapshotBaseFile) -> Result<SnapshotBase, String> {
    let SnapshotBaseFile {
        seq,
        files,
        bytes,
        download_ms,
        owner,
        creation_entry_id,
        through,
        taken_at_ms,
        manifest_blob_id,
        relay,
    } = file;
    Ok(SnapshotBase {
        seq,
        files,
        bytes,
        download_ms,
        owner: NodeKey::from_hex(&owner).map_err(|_| "invalid owner".to_owned())?,
        creation_entry_id,
        through: through
            .into_iter()
            .map(through_from_disk)
            .collect::<Result<Vec<_>, _>>()?,
        taken_at_ms,
        manifest_blob_id,
        relay,
    })
}
