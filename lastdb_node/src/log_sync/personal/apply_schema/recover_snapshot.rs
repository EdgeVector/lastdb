//! Temporary read-only snapshot inspection for schema-fence and lowered-window record recovery.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use fold_db::fold_db_core::factory::create_fold_db_with_options;
use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::record_value::FileMarker;
use fold_db::schema::types::{KeyValue, Schema};
use fold_db::storage::config::DatabaseConfig;
use zeroize::Zeroizing;

use super::super::apply::failed;
use super::super::attachment_index::{Position, Row};
use super::super::snapshot_entry::SnapshotStream;
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::install_database_snapshot;
use super::super::{attachment_cache, attachment_links, files, Ctx};
use super::recover::RecoveredRecords;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

const TEMP_SNAP_PREFIX: &str = "recover-snap-";

pub(super) type SnapshotReplayData = (RecoveredRecords, BTreeMap<String, ReplayStamp>);

pub(super) struct SnapshotQuery<'a> {
    pub(super) notices: &'a super::recover_blob::Notices,
    pub(super) bounds: (&'a ReplayStamp, Option<&'a ReplayStamp>),
    pub(super) target: &'a Schema,
    pub(super) filter_digests: Option<&'a BTreeSet<String>>,
    pub(super) known_keys: &'a BTreeMap<String, KeyValue>,
}

pub(super) fn has_snapshot_stream(ctx: &Ctx<'_>, streams: &[RelayStream]) -> bool {
    let snap_stream = SnapshotStream::from_ctx(ctx);
    streams
        .iter()
        .any(|s| s.is(snap_stream.node_hex, snap_stream.device_hex) && s.head_seq > 0)
}

/// Download and open the relay's verified snapshot in a disposable staging directory
/// when a snapshot exists on `streams`, extracting compatible records and tombstones in
/// `query.bounds` before shutting down and removing the temporary directory.
pub(super) async fn collect_from_snapshot(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    query: &SnapshotQuery<'_>,
) -> Result<SnapshotReplayData, String> {
    if !has_snapshot_stream(ctx, streams) {
        return Ok((BTreeMap::new(), BTreeMap::new()));
    }
    let snap_stream = SnapshotStream::from_ctx(ctx);
    let incoming_dir = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR);
    clear_stale_temp_snapshots(&incoming_dir);
    let temp_root = incoming_dir.join(format!(
        "{TEMP_SNAP_PREFIX}{}",
        uuid::Uuid::new_v4().simple()
    ));
    let temp_data = temp_root.join(disk_format::layout::DATABASE_DATA_DIR);
    let result = read_temp_snapshot(ctx, client, streams, &snap_stream, &temp_data, query).await;
    let _ = manifest::remove_tree(&temp_root);
    result
}

async fn read_temp_snapshot(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    snap_stream: &SnapshotStream<'_>,
    temp_data: &Path,
    query: &SnapshotQuery<'_>,
) -> Result<SnapshotReplayData, String> {
    if install_database_snapshot(temp_data, snap_stream, client, streams)
        .await?
        .is_none()
    {
        return Ok((BTreeMap::new(), BTreeMap::new()));
    }
    // This private temporary store carries the verified file index from
    // the same signed snapshot. Only selected record versions survive it.
    let index = if client.uses_named_files() {
        let data = temp_data.to_owned();
        let db = ctx.database_id.clone();
        let key = Zeroizing::new(*ctx.sealer.content_key());
        tokio::task::spawn_blocking(move || attachment_links::restored_at(&data, &db, &key))
            .await
            .map_err(|_| "the recovery file index reader stopped")??
    } else {
        BTreeMap::new()
    };
    let database = ctx
        .host
        .databases
        .get(&ctx.database_id)
        .ok_or_else(|| "the database store is not open for snapshot recovery".to_owned())?;
    let seed = Zeroizing::new(ctx.host.keypair.secret_key_bytes());
    let content_keys = database.keys.content_keys(&seed, &ctx.database_id)?;
    let snap_store = create_fold_db_with_options(
        &DatabaseConfig::local(temp_data.to_path_buf()),
        &content_keys,
        &ctx.host.keypair,
        crate::host::store_open::fold_db_options(false, None),
    )
    .await
    .map_err(|error| format!("the snapshot store could not be opened for recovery: {error}"))?;
    let mut selected = Vec::new();
    let extracted = snap_store
        .mutation_manager()
        .extract_snapshot_replay_entries(
            (!index.is_empty()).then_some(&mut selected),
            query.bounds,
            query.target,
            query.filter_digests,
            query.known_keys,
            ctx.store.mutation_manager(),
        )
        .await
        .map_err(|error| failed("a schema snapshot predecessor could not be read", &error));
    let _ = snap_store.shutdown().await;
    drop(snap_store);
    let mut extracted = extracted?;
    verify_snapshot_files(&index, &selected)?;
    query
        .notices
        .annotate_snapshot(ctx, client, &mut extracted.0, &mut selected)
        .await?;
    preserve_files(ctx, client, index, selected).await?;
    Ok(extracted)
}

fn file_position(stamp: &ReplayStamp) -> Result<Option<Position>, String> {
    let source = stamp.file_source()?;
    Ok((source.seq > 0).then_some(Position {
        signer: source.signer,
        stream: source.stream,
        seq: source.seq,
    }))
}

/// Verify each original file before a later notice can replace its carrier.
/// For pre-sync files the exact versioned path in this snapshot is the binding.
fn verify_snapshot_files(
    index: &BTreeMap<String, Row>,
    selected: &[(String, FileMarker, ReplayStamp)],
) -> Result<(), String> {
    const INVALID: &str = "a recovery snapshot file differs from its signed reference";
    for (path, marker, stamp) in selected {
        let row = index.get(path).ok_or(INVALID)?;
        let position = file_position(stamp)?;
        if marker.size_bytes.checked_add(files::ENVELOPE_OVERHEAD) != Some(row.source.bytes)
            || row
                .content_sha256
                .as_ref()
                .is_some_and(|hash| hash != &marker.sha256)
            || row.source.position.as_ref().is_some_and(|source| {
                Some(source) != position.as_ref() && !attachment_links::legacy(row)
            })
        {
            return Err(INVALID.into());
        }
    }
    Ok(())
}

/// Only check remote availability for references still needed after notices.
/// Persist them before replay without downloading the file contents.
async fn preserve_files(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    mut index: BTreeMap<String, Row>,
    selected: Vec<(String, FileMarker, ReplayStamp)>,
) -> Result<(), String> {
    if selected.is_empty() {
        return Ok(());
    }
    let mut wanted = Vec::with_capacity(selected.len());
    for (path, _, stamp) in selected {
        let row = index
            .remove(&path)
            .ok_or("invalid recovery snapshot file selection")?;
        let position = file_position(&stamp)?;
        client
            .check_attachment(&ctx.database_id, &row.source.blob_id, row.source.bytes)
            .await?;
        wanted.push((position, row));
    }
    let db = ctx.database_id.clone();
    let home = ctx.host.home.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    tokio::task::spawn_blocking(move || {
        attachment_links::protect(&crate::host::owned::Tables::data_dir(&home, &db))?;
        for (position, row) in wanted {
            attachment_cache::keep_recovered(&home, &db, &key, position.as_ref(), &row)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| "the recovery file reference writer stopped")?
}

fn clear_stale_temp_snapshots(incoming_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(incoming_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|text| text.starts_with(TEMP_SNAP_PREFIX))
        {
            let _ = manifest::remove_tree(&entry.path());
        }
    }
}
