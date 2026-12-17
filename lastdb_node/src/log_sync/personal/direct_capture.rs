//! Pin a native direct-R2 snapshot only when the applied heads are all at complete file cuts.

use std::path::Path;
use std::sync::Arc;

use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use fold_db::storage::disk_pack::NativeCloudWorkGuard;
use relay_protocol::r2_sync::{
    DirectSnapshotManifest, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX,
};

use super::{database, direct_snapshot, direct_turn::OwnerProgress, engine, member_streams, Ctx};
use crate::host::{databases::KeySource, Host};

/// A pinned native cut plus its verified direct-R2 manifest. Dropping it releases the pin.
pub struct CapturedOwnerSnapshot {
    cut: DatabaseSnapshot,
    manifest: DirectSnapshotManifest,
    _work: NativeCloudWorkGuard,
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
    if !host.databases.is_serving(&database)
        || database.is_shared()
        || !matches!(&database.keys, KeySource::SeedAndId)
    {
        return Err("direct R2 snapshot requires an isolated owned database".into());
    }
    let entry = database::held_creation(host, &database)
        .await?
        .ok_or("direct R2 snapshot requires a verified creation")?;
    let ctx = Ctx {
        host,
        target: Arc::new(super::SyncDatabase::of(host, &database, entry)?),
    };
    if !member_streams::members(&ctx).await?.is_empty()
        || roster.creation_id != ctx.creation_entry_id.to_hex()
        || progress.creation_id != roster.creation_id
        || progress.generation != roster.generation
    {
        return Err("direct R2 snapshot scope differs from its verified stream state".into());
    }
    let cursors = snapshot_cursors(roster, &progress)?;
    let work = NativeCloudWorkGuard::acquire().map_err(|error| error.to_string())?;
    let Some(cut) = ctx
        .store
        .db_ops()
        .capture_synced_snapshot()
        .await
        .map_err(|_| "cannot capture native direct R2 snapshot")?
    else {
        return Ok(None);
    };
    let creation_id = progress.creation_id.clone();
    let generation = progress.generation.clone();
    let roster_revision = roster.revision;
    let (cut, manifest) = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let files = direct_snapshot::publish::inventory(&cut)?;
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
        ))
    })
    .await
    .map_err(|_| "native direct R2 snapshot worker stopped")??;
    manifest.validate_capture(roster)?;
    direct_snapshot::native_positions(
        &manifest,
        roster,
        ctx.creation_entry.header().signer,
        &cut.heads,
    )?;
    Ok(Some(CapturedOwnerSnapshot {
        cut,
        manifest,
        _work: work,
    }))
}

fn snapshot_cursors(
    roster: &StreamRegistry,
    progress: &OwnerProgress,
) -> Result<Vec<SnapshotCursor>, String> {
    roster
        .streams
        .iter()
        .map(|stream| match progress.streams.get(&stream.stream) {
            Some(cursor) if cursor.stream == stream.stream => Ok(cursor.clone()),
            None if stream.first_mutation_seq == 1 => Ok(SnapshotCursor {
                stream: stream.stream.clone(),
                next_bundle_index: FIRST_BUNDLE_INDEX,
                next_mutation_seq: 1,
                last_entry_id: None,
            }),
            _ => Err("direct R2 snapshot would omit a required bundle cursor".into()),
        })
        .collect()
}
