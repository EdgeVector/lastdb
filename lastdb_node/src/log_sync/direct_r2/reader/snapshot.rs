//! Choose, check and adopt the snapshot a reader starts from.

use std::collections::BTreeSet;

use app_identity_crypto::VerifyingKey;
use cloud_log_storage::{
    decode_overlapping_bundle, open_object, verify_metadata, DirectSnapshotManifest,
    SnapshotCursor, StreamRegistry,
};
use fold_db::fold_db_core::FoldDB;
use futures::{stream, StreamExt, TryStreamExt};
use mutation_log::{DatabaseId, NodeKey, SignedEntry};
use relay_protocol::MANIFEST_LIMIT;

use super::{cursor_at, Source};
use crate::log_sync::direct_r2::read::LogFile;
use crate::log_sync::direct_r2::{lookup, paths, Fetch, OwnerProgress};
use crate::log_sync::personal::cited;
use crate::log_sync::personal::direct_snapshot::{
    check_roster, native_positions, staged_creation, validate_native, SelectedSnapshot,
};

/// How many writers [`continued`] checks at once.
const STREAMS_AT_ONCE: usize = 8;

/// The newest verified snapshot of `database_id` with its writers, or `None` before the
/// owner published one. The flag says whether the service keeps the navigation objects.
///
/// # Errors
/// Refuses missing or invalid navigation, a wrong signature, or a scope mismatch.
pub(in crate::log_sync) async fn select(
    source: &Source<'_>,
    database_id: &str,
    owner: &VerifyingKey,
) -> Result<Option<(SelectedSnapshot, bool)>, String> {
    let path = paths::latest_key(source.locator, database_id, source.prefix)?;
    let Fetch::Found(raw) = source.read.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let latest = lookup::latest(&raw.bytes, &path, source.key, owner)?;
    let max = usize::try_from(latest.manifest_bytes)
        .ok()
        .filter(|bytes| (*bytes as u64) <= MANIFEST_LIMIT)
        .ok_or("direct R2 latest names an oversized manifest")?;
    let path = paths::manifest_key(
        source.locator,
        database_id,
        &latest.generation,
        &latest.manifest_id,
        source.prefix,
    )?;
    let Fetch::Found(data) = source.read.get(&path, max).await? else {
        return Err("direct R2 latest names a missing manifest".into());
    };
    latest.verify_manifest_bytes(&data.bytes)?;
    let plain = open_object(&path, source.key, &data.bytes).map_err(|error| error.to_string())?;
    let manifest: DirectSnapshotManifest = verify_metadata(&path, owner, &plain)?;
    latest.verify_manifest_identity(&manifest)?;
    validate_native(&manifest)?;
    let (roster, directory) = roster(source, database_id, owner).await?;
    if lookup::is_directory(&raw.bytes) != directory {
        return Err("direct R2 snapshot and stream registry formats disagree".into());
    }
    check_roster(&manifest, &roster, NodeKey::from_bytes(owner.to_bytes()))?;
    let selected = SelectedSnapshot {
        latest,
        manifest,
        roster,
        latest_etag: raw.etag,
    };
    Ok(Some((selected, directory)))
}

/// The verified writers of `database_id`, and whether the service keeps the list.
///
/// # Errors
/// Refuses a missing or invalid list, and one without a stream of the owner.
pub(in crate::log_sync) async fn roster(
    source: &Source<'_>,
    database_id: &str,
    owner: &VerifyingKey,
) -> Result<(StreamRegistry, bool), String> {
    find_roster(source, database_id, owner)
        .await?
        .ok_or_else(|| "direct R2 has no signed stream registry".into())
}

/// As [`roster`]. `None` when the list is gone.
pub(in crate::log_sync) async fn find_roster(
    source: &Source<'_>,
    database_id: &str,
    owner: &VerifyingKey,
) -> Result<Option<(StreamRegistry, bool)>, String> {
    let path = paths::streams_key(source.locator, database_id, source.prefix)?;
    let Fetch::Found(raw) = source.read.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let roster = lookup::roster(&raw.bytes, &path, source.key, owner)?;
    let signer = NodeKey::from_bytes(owner.to_bytes()).to_hex();
    if !roster.streams.iter().any(|stream| stream.signer == signer) {
        return Err("direct R2 stream registry has no owner stream".into());
    }
    Ok(Some((roster, lookup::is_directory(&raw.bytes))))
}

/// Where a reader of `roster` starts: after `cursors`. A writer that the snapshot does not
/// know gets its position from the store when it is first read ([`hold_position`]).
///
/// [`hold_position`]: crate::log_sync::personal::direct_turn::hold_position
pub(in crate::log_sync) fn progress(
    roster: &StreamRegistry,
    cursors: &[SnapshotCursor],
) -> OwnerProgress {
    OwnerProgress {
        creation_id: roster.creation_id.clone(),
        generation: roster.generation.clone(),
        prefix: None,
        prefix_epoch: 0,
        streams: cursors
            .iter()
            .map(|cursor| (cursor.stream.clone(), cursor.clone()))
            .collect(),
        ends: std::collections::BTreeMap::new(),
    }
}

/// The streams of `old` whose next file continues the entry that `old` ends with. This node
/// applied that file and every later one, so its own position continues that entry too.
///
/// # Errors
/// Refuses a transport failure, a missing file, and one that starts another chain.
pub(in crate::log_sync) async fn continued(
    source: &Source<'_>,
    database: DatabaseId,
    roster: &StreamRegistry,
    old: &DirectSnapshotManifest,
    now: &DirectSnapshotManifest,
) -> Result<BTreeSet<String>, String> {
    let advanced = old.cursors.iter().filter(|held| {
        held.last_entry_id.is_some()
            && now.cursors.iter().any(|at| {
                at.stream == held.stream
                    && at.next_bundle_index.get() > held.next_bundle_index.get()
            })
    });
    let checks: Vec<_> = advanced
        .map(|held| async move {
            let row = roster.streams.iter().find(|row| row.stream == held.stream);
            let row = row.ok_or("direct R2 snapshot names an unregistered stream")?;
            let cursor = cursor_at(database, row, held)?;
            let object = paths::bundle_key(
                source.locator,
                &database.to_hex(),
                &old.generation,
                &held.stream,
                held.next_bundle_index,
                source.prefix,
            )?;
            let limit = relay_protocol::MAX_SEGMENT_BYTES as usize;
            match source.read.open_file(&object, source.key, limit).await? {
                LogFile::Found(file) => decode_overlapping_bundle(&file.bytes, cursor)?,
                LogFile::Missing | LogFile::Larger => {
                    return Err("direct R2 has no usable file after its snapshot".to_owned())
                }
            };
            Ok(held.stream.clone())
        })
        .collect();
    stream::iter(checks)
        .buffer_unordered(STREAMS_AT_ONCE)
        .try_collect()
        .await
}

/// Make a staged store this node's own: check that its content is what the owner signed,
/// remove the rows of the device that took the snapshot, and move the local clock past it.
/// Call it once, before the store serves a request.
///
/// # Errors
/// Refuses a store that differs from its signed snapshot, and local storage failures.
pub(in crate::log_sync) async fn adopt(
    store: &FoldDB,
    database_id: &str,
    owner: NodeKey,
    selected: &SelectedSnapshot,
) -> Result<SignedEntry, String> {
    adopt_with_own(store, database_id, owner, selected, None).await
}

pub(in crate::log_sync) async fn adopt_with_own(
    store: &FoldDB,
    database_id: &str,
    owner: NodeKey,
    selected: &SelectedSnapshot,
    own: Option<fold_db::storage::disk_backup::accepted::OwnStream>,
) -> Result<SignedEntry, String> {
    let creation = staged_creation(store, database_id, owner, &selected.latest.creation_id).await?;
    let runtime = store.db_ops().native_runtime();
    let heads = runtime
        .stream_head_rows()
        .await
        .map_err(|error| error.to_string())?;
    let own_order = own.as_ref().map_or(0, |stream| stream.head.time);
    let floor = native_positions(&selected.manifest, &selected.roster, owner, &heads)?
        .iter()
        .map(|position| position.time)
        .max()
        .unwrap_or(0)
        .max(creation.header().time_ms)
        .max(own_order);
    runtime
        .adopt_restored_snapshot(own)
        .await
        .map_err(|error| error.to_string())?;
    store
        .mutation_manager()
        .seed_restored_author_clock(floor, None)
        .await
        .map_err(|error| error.to_string())?;
    store
        .schema_manager()
        .recover_blocked_schemas()
        .await
        .map_err(|error| error.to_string())?;
    cited::keep_creation(store, &creation).await?;
    Ok(creation)
}
