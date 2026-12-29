//! Remove the stored objects that a published snapshot replaces.
//!
//! The newest snapshot stays, and so do its log and the one before. A device that did not see
//! the log move yet finds the end of the old log there. A device that was away for longer
//! starts again from the snapshot. The listing of the service says what is stored, so what an
//! interrupted attempt left goes too, and nothing is journaled. A failure here changes nothing
//! about the snapshot: the next one removes what is left.

use std::collections::{BTreeMap, BTreeSet};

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
    pub prefix: Option<String>,
}

impl Named {
    /// `before` is the prefix of the snapshot before this one. `newest` turns false once a
    /// newer cut of this database is under way.
    pub(super) async fn clear(
        &self,
        write: &DirectWriter,
        seed: &[u8; 32],
        database: &str,
        before: Option<&str>,
        newest: impl Fn() -> bool,
    ) {
        if let Err(error) = self.run(write, seed, database, before, newest).await {
            tracing::warn!(target: "lastdbd::log_sync", id = database, %error, "replaced direct R2 objects stay until the next snapshot");
        }
    }

    async fn run(
        &self,
        write: &DirectWriter,
        seed: &[u8; 32],
        database: &str,
        before: Option<&str>,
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
        let (here, elsewhere): (Vec<_>, Vec<_>) = objects
            .into_iter()
            .filter(|object| object.target.database_id() == Some(database))
            .partition(|object| object.prefix == self.prefix);
        self.drop_retired(write, database, before, elsewhere, &newest)
            .await?;
        let targets = self.replaced(&files, here);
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

    /// Drop what is stored under other prefixes, except the log of the one before.
    async fn drop_retired(
        &self,
        write: &DirectWriter,
        database: &str,
        before: Option<&str>,
        objects: Vec<StoredObject>,
        newest: &impl Fn() -> bool,
    ) -> Result<(), String> {
        let mut by_prefix: BTreeMap<Option<String>, Vec<WriteTarget>> = BTreeMap::new();
        for object in objects {
            if object.prefix.as_deref() == before && !is_snapshot(&object.target) {
                continue;
            }
            by_prefix
                .entry(object.prefix)
                .or_default()
                .push(object.target);
        }
        let mut batches = Vec::new();
        for (old_prefix, targets) in by_prefix {
            for chunk in targets.chunks(MAX_CLOUD_LOG_DROP) {
                batches.push((old_prefix.clone(), chunk.to_vec()));
            }
        }
        let drops: Vec<_> = batches
            .into_iter()
            .map(|(old_prefix, batch)| async move {
                if !newest() {
                    return Ok(false);
                }
                write
                    .drop_retired_prefix(database, old_prefix, batch)
                    .await
                    .map_err(String::from)
            })
            .collect();
        let mut drops = stream::iter(drops).buffer_unordered(DROPS_AT_ONCE);
        let mut failed = Ok(());
        while let Some(dropped) = drops.next().await {
            match dropped {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => failed = Err(error),
            }
        }
        failed
    }

    /// The listed objects of older snapshots that this one does not hold.
    fn replaced(&self, files: &BTreeSet<String>, objects: Vec<StoredObject>) -> Vec<WriteTarget> {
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
            .filter(goes)
            .collect()
    }
}

/// Whether `target` belongs to a snapshot and not to a log. Without its `latest` an old prefix
/// also tells an idle device to ask where the database is.
fn is_snapshot(target: &WriteTarget) -> bool {
    matches!(
        target,
        WriteTarget::Latest { .. }
            | WriteTarget::Manifest { .. }
            | WriteTarget::SnapshotFile { .. }
            | WriteTarget::Evidence {
                fact: AnnouncementKind::Snapshot { .. },
                ..
            }
    )
}
