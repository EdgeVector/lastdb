//! Exhaustive codecs mapping runtime snapshot/catch-up domain structs to and from
//! canonical `disk_format::dto_sync` persisted DTOs.

use disk_format::dto_sync::{
    SnapshotBaseFile, SnapshotFileEntryFile, SnapshotLastFile, SnapshotManifestFile,
    SnapshotThroughFile,
};
use mutation_log::{DeviceId, EntryHash, NodeKey, SnapshotThrough};

use super::snapshot_manifest::{FileEntry, Manifest};
use super::snapshot_restore::SnapshotBase;
use super::snapshot_state::Last;

pub(super) fn through_to_disk(position: &SnapshotThrough) -> SnapshotThroughFile {
    SnapshotThroughFile {
        writer_key: position.writer_key().as_ref().map(NodeKey::to_hex),
        device_id: position.device_id().to_hex(),
        writer_seq: position.writer_seq,
        entry_hash: position.entry_hash.to_hex(),
        order: position.order,
    }
}

pub(super) fn through_from_disk(file: SnapshotThroughFile) -> Result<SnapshotThrough, String> {
    let SnapshotThroughFile {
        writer_key,
        device_id,
        writer_seq,
        entry_hash,
        order,
    } = file;
    let writer_key = writer_key
        .map(|hex| NodeKey::from_hex(&hex).map_err(|_| "invalid writer key".to_owned()))
        .transpose()?;
    let device_id = DeviceId::from_hex(&device_id).map_err(|_| "invalid device id".to_owned())?;
    let entry_hash =
        EntryHash::from_hex(&entry_hash).map_err(|_| "invalid entry hash".to_owned())?;
    Ok(SnapshotThrough::from_parts(
        writer_key, device_id, writer_seq, entry_hash, order,
    ))
}

pub(super) fn manifest_to_disk(manifest: &Manifest) -> SnapshotManifestFile {
    let Manifest {
        version,
        upload_id,
        files,
    } = manifest;
    SnapshotManifestFile {
        version: Some(*version),
        upload_id: upload_id.clone(),
        files: files
            .iter()
            .map(
                |FileEntry {
                     path,
                     bytes,
                     sha256,
                 }| SnapshotFileEntryFile {
                    path: path.clone(),
                    bytes: *bytes,
                    sha256: sha256.clone(),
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
        // A manifest kept before manifests named their version reads as that version, as
        // `SnapshotManifest::read_stored` reads one from the relay.
        version: version.unwrap_or(relay_protocol::MANIFEST_VERSION),
        upload_id,
        files: files
            .into_iter()
            .map(
                |SnapshotFileEntryFile {
                     path,
                     bytes,
                     sha256,
                 }| FileEntry {
                    path,
                    bytes,
                    sha256,
                },
            )
            .collect(),
    }
}

pub(super) fn last_to_disk(last: &Last) -> SnapshotLastFile {
    let Last {
        own_seq,
        relay,
        through,
        manifest,
        report,
    } = last;
    SnapshotLastFile {
        own_seq: *own_seq,
        relay: relay.clone(),
        through: through.iter().map(through_to_disk).collect(),
        manifest: manifest_to_disk(manifest),
        report: report.clone(),
    }
}

pub(super) fn last_from_disk(file: SnapshotLastFile) -> Result<Last, String> {
    let SnapshotLastFile {
        own_seq,
        relay,
        through,
        manifest,
        report,
    } = file;
    Ok(Last {
        own_seq,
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
        snapshot_seq,
        files,
        bytes,
        download_ms,
        publisher,
        birth_hash,
        through,
        taken_at_ms,
        manifest_sha256,
        relay,
    } = base;
    SnapshotBaseFile {
        snapshot_seq: *snapshot_seq,
        files: *files,
        bytes: *bytes,
        download_ms: *download_ms,
        publisher: publisher.to_hex(),
        birth_hash: birth_hash.clone(),
        through: through.iter().map(through_to_disk).collect(),
        taken_at_ms: *taken_at_ms,
        manifest_sha256: manifest_sha256.clone(),
        relay: relay.clone(),
    }
}

pub(super) fn base_from_disk(file: SnapshotBaseFile) -> Result<SnapshotBase, String> {
    let SnapshotBaseFile {
        snapshot_seq,
        files,
        bytes,
        download_ms,
        publisher,
        birth_hash,
        through,
        taken_at_ms,
        manifest_sha256,
        relay,
    } = file;
    Ok(SnapshotBase {
        snapshot_seq,
        files,
        bytes,
        download_ms,
        publisher: NodeKey::from_hex(&publisher).map_err(|_| "invalid publisher".to_owned())?,
        birth_hash,
        through: through
            .into_iter()
            .map(through_from_disk)
            .collect::<Result<Vec<_>, _>>()?,
        taken_at_ms,
        manifest_sha256,
        relay,
    })
}
