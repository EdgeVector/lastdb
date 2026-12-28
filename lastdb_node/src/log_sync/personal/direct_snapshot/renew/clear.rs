//! Remove the stored objects that a published snapshot replaces.
//!
//! The newest snapshot stays, and every log file does: a reader takes a missing log file for
//! the end of the log, so a device that was away for long must still find its next one. The
//! listing of the service says what is stored, so what an interrupted attempt left goes too,
//! and nothing is journaled. A failure here changes nothing about the snapshot: the next one
//! removes what is left.

use std::collections::BTreeSet;

use cloud_log_storage::{
    directory::AnnouncementKind, snapshot_file_id, DirectSnapshotManifest, LatestSnapshot,
    StoredObject, WriteTarget, MAX_CLOUD_LOG_DROP,
};
use futures::{stream, StreamExt};
use relay_protocol::decode_hex32;

use super::super::db_key;
use super::super::files::is_stored;
use crate::log_sync::direct_r2::DirectWriter;

/// Drops under way at once. Each counts on the same row of the database.
const DROPS_AT_ONCE: usize = 2;

/// The snapshot that was just published.
pub(in super::super) struct Named {
    pub latest: LatestSnapshot,
    pub manifest: DirectSnapshotManifest,
}

impl Named {
    /// `newest` turns false once a newer cut of this database is under way.
    pub(super) async fn clear(
        &self,
        write: &DirectWriter,
        seed: &[u8; 32],
        database: &str,
        newest: impl Fn() -> bool,
    ) {
        if let Err(error) = self.run(write, seed, database, newest).await {
            tracing::warn!(target: "lastdbd::log_sync", id = database, %error, "replaced direct R2 objects stay until the next snapshot");
        }
    }

    async fn run(
        &self,
        write: &DirectWriter,
        seed: &[u8; 32],
        database: &str,
        newest: impl Fn() -> bool,
    ) -> Result<(), String> {
        let key = db_key(seed, database)?;
        let mut files = BTreeSet::new();
        for file in self.manifest.files.iter().filter(|file| is_stored(file)) {
            let digest = decode_hex32(&file.blob_id).ok_or("invalid snapshot file checksum")?;
            files.insert(snapshot_file_id(&key, &digest));
        }
        let Some(objects) = write.stored_objects(database).await? else {
            return Ok(());
        };
        let targets = self.replaced(database, &files, objects);
        let (revision, manifest_id) = (self.latest.revision, &self.latest.manifest_id);
        let newest = &newest;
        let drops: Vec<_> = targets
            .chunks(MAX_CLOUD_LOG_DROP)
            .map(|batch| {
                let batch = batch.to_vec();
                async move {
                    if !newest() {
                        return Ok(false);
                    }
                    write
                        .drop_stored(database, revision, manifest_id, batch)
                        .await
                        .map_err(String::from)
                }
            })
            .collect();
        let mut drops = stream::iter(drops).buffer_unordered(DROPS_AT_ONCE);
        let mut failed = Ok(());
        while let Some(dropped) = drops.next().await {
            match dropped {
                Ok(true) => {}
                // The next snapshot clears what this one leaves.
                Ok(false) => break,
                Err(error) => failed = Err(error),
            }
        }
        failed
    }

    /// The listed objects of older snapshots that this one does not hold.
    fn replaced(
        &self,
        database: &str,
        files: &BTreeSet<String>,
        objects: Vec<StoredObject>,
    ) -> Vec<WriteTarget> {
        let goes = |target: &WriteTarget| match target {
            WriteTarget::Manifest { manifest_id, .. } => *manifest_id != self.latest.manifest_id,
            WriteTarget::SnapshotFile {
                generation,
                file_id,
                ..
            } => *generation != self.manifest.generation || !files.contains(file_id),
            WriteTarget::Evidence {
                fact: AnnouncementKind::Snapshot { revision, .. },
                ..
            } => *revision < self.latest.revision,
            _ => false,
        };
        objects
            .into_iter()
            .map(|object| object.target)
            .filter(|target| target.database_id() == Some(database) && goes(target))
            .collect()
    }
}
