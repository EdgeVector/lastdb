//! Pin a native direct-R2 snapshot only when the applied heads are all at complete file cuts.

use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::{DirectSnapshotManifest, SnapshotCursor, StreamRegistry};
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use mutation_log::SnapshotThrough;

use super::attachment_links::Cut as Links;
use super::{
    database, direct_snapshot, direct_turn::position_after, direct_turn::OwnerProgress, engine,
    Ctx, SyncDatabase,
};
use super::{snapshot_manifest, snapshot_slot};
use crate::host::{databases::KeySource, Host};

/// A pinned native cut plus its verified direct-R2 manifest. Dropping it releases the pin.
pub struct CapturedOwnerSnapshot {
    pub(super) cut: DatabaseSnapshot,
    pub(super) manifest: DirectSnapshotManifest,
    /// The position of every writer in the cut.
    pub(super) through: Vec<SnapshotThrough>,
    /// The record files of the cut. Not `linked` when their bytes are in the cut itself.
    pub(super) links: Links,
    pub(super) target: Arc<SyncDatabase>,
}

impl CapturedOwnerSnapshot {
    /// The pinned native files, not a caller-assembled cut.
    #[must_use]
    pub const fn cut(&self) -> &DatabaseSnapshot {
        &self.cut
    }

    /// The verified checkpoint from the durable complete-file cursor journal.
    #[must_use]
    pub const fn manifest(&self) -> &DirectSnapshotManifest {
        &self.manifest
    }
}

/// Capture the explicitly selected disposable owner only. Ordinary writes and relay-mode
/// snapshots do not use this entry point.
///
/// # Errors
/// Refuses a non-owner or mismatched persisted progress and native heads. A store whose
/// accepted writes are not fully settled returns no cut and can be retried later.
pub async fn capture_owner_snapshot(
    host: &Host,
    database_id: &str,
    roster: &StreamRegistry,
    cursor_journal: &Path,
    pending_upload: &Path,
    revision: u64,
) -> Result<Option<CapturedOwnerSnapshot>, String> {
    let journals = (cursor_journal, pending_upload);
    capture(host, database_id, roster, journals, revision, false).await
}

/// As [`capture_owner_snapshot`]. With `links`, the record files stay on the attachment relay
/// and the cut only names them: this device need not hold their bytes.
pub(super) async fn capture(
    host: &Host,
    database_id: &str,
    roster: &StreamRegistry,
    (cursor_journal, pending_upload): (&Path, &Path),
    revision: u64,
    links: bool,
) -> Result<Option<CapturedOwnerSnapshot>, String> {
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    if pending_upload
        .try_exists()
        .map_err(|_| "cannot inspect direct R2 pending upload")?
    {
        return Ok(None);
    }
    let progress = OwnerProgress::load(cursor_journal)?;
    let database = host
        .databases
        .find(database_id)
        .ok_or("direct R2 snapshot database is not open")?
        .map_err(|_| "direct R2 snapshot database is not serving")?;
    if !host.databases.is_serving(&database) || !matches!(&database.keys, KeySource::SeedAndId) {
        return Err("direct R2 snapshot requires a database of this owner".into());
    }
    let entry = database::held_creation(host, &database)
        .await?
        .ok_or("direct R2 snapshot requires a verified creation")?;
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, entry)?),
        log: None,
    };
    if roster.creation_id != ctx.creation_entry_id.to_hex()
        || progress.creation_id != roster.creation_id
        || progress.generation != roster.generation
    {
        return Err("direct R2 snapshot scope differs from its verified stream state".into());
    }
    // Held for the cut alone. The pinned files need no guard while they go up. A turn never
    // waits here: the other database wakes it.
    let Some(_slot) = snapshot_slot::take(database_id, false).await else {
        return Ok(None);
    };
    let store = ctx.store.db_ops();
    let captured = if links {
        store.capture_synced_snapshot_for_refs().await
    } else {
        store.capture_synced_snapshot().await
    };
    let Some(cut) = captured.map_err(|_| "cannot capture native direct R2 snapshot")? else {
        return Ok(None);
    };
    let cursors = snapshot_cursors(roster, &progress, &cut.heads)?;
    let creation_id = progress.creation_id.clone();
    let generation = progress.generation.clone();
    let roster_revision = roster.revision;
    let (cut, manifest, links) = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let live = if links {
            Some(cut.live_file_refs()?)
        } else {
            None
        };
        let (files, linked) = if links {
            let named = live.as_ref().is_some_and(|files| !files.is_empty());
            snapshot_manifest::cloud_inventory(&cut, named)?
        } else {
            (direct_snapshot::publish::inventory(&cut)?, false)
        };
        Ok((
            cut,
            DirectSnapshotManifest {
                creation_id,
                generation,
                revision,
                roster_revision,
                files,
                cursors,
            },
            Links { linked, live },
        ))
    })
    .await
    .map_err(|_| "native direct R2 snapshot worker stopped")??;
    manifest.validate_capture(roster)?;
    let through = direct_snapshot::native_positions(
        &manifest,
        roster,
        ctx.creation_entry.header().signer,
        &cut.heads,
    )?;
    Ok(Some(CapturedOwnerSnapshot {
        cut,
        manifest,
        through,
        links,
        target: ctx.target,
    }))
}

/// Where each registered writer continues after the cut. A writer without a file cursor
/// continues the last entry of its that the cut holds, so its history needs no log file.
fn snapshot_cursors(
    roster: &StreamRegistry,
    progress: &OwnerProgress,
    heads: &[(String, ReplayStreamHead)],
) -> Result<Vec<SnapshotCursor>, String> {
    roster
        .streams
        .iter()
        .map(|stream| match progress.streams.get(&stream.stream) {
            Some(cursor) if cursor.stream == stream.stream => Ok(cursor.clone()),
            Some(_) => Err("direct R2 snapshot cursor names the wrong stream".into()),
            None => {
                let name = format!("{}:{}", stream.signer, stream.stream);
                let head = heads.iter().find(|(held, _)| *held == name);
                position_after(stream, head.map(|(_, head)| head))
            }
        })
        .collect()
}
