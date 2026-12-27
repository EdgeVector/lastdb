//! Choose, check and adopt the snapshot a reader starts from.

use app_identity_crypto::VerifyingKey;
use cloud_log_storage::{
    open_object, verify_metadata, DirectSnapshotManifest, ObjectKey, SnapshotCursor, StreamRegistry,
};
use fold_db::fold_db_core::FoldDB;
use mutation_log::{NodeKey, SignedEntry};
use relay_protocol::MANIFEST_LIMIT;

use super::{start_of, Source};
use crate::log_sync::direct_r2::{lookup, Fetch, OwnerProgress};
use crate::log_sync::personal::cited;
use crate::log_sync::personal::direct_snapshot::{
    check_roster, native_positions, staged_creation, validate_native, SelectedSnapshot,
};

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
    let path = ObjectKey::latest(source.locator, database_id)?;
    let Fetch::Found(raw) = source.read.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let latest = lookup::latest(&raw.bytes, &path, source.key, owner)?;
    let max = usize::try_from(latest.manifest_bytes)
        .ok()
        .filter(|bytes| (*bytes as u64) <= MANIFEST_LIMIT)
        .ok_or("direct R2 latest names an oversized manifest")?;
    let path = ObjectKey::snapshot_manifest(
        source.locator,
        database_id,
        &latest.generation,
        &latest.manifest_id,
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
    let path = ObjectKey::streams(source.locator, database_id)?;
    let Fetch::Found(raw) = source.read.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Err("direct R2 has no signed stream registry".into());
    };
    let roster = lookup::roster(&raw.bytes, &path, source.key, owner)?;
    let signer = NodeKey::from_bytes(owner.to_bytes()).to_hex();
    if !roster.streams.iter().any(|stream| stream.signer == signer) {
        return Err("direct R2 stream registry has no owner stream".into());
    }
    Ok((roster, lookup::is_directory(&raw.bytes)))
}

/// Where a reader of `roster` starts: after `cursors`, and at the first file of every
/// writer the snapshot does not know.
pub(in crate::log_sync) fn progress(
    roster: &StreamRegistry,
    cursors: &[SnapshotCursor],
) -> OwnerProgress {
    let mut streams: std::collections::BTreeMap<_, _> = cursors
        .iter()
        .map(|cursor| (cursor.stream.clone(), cursor.clone()))
        .collect();
    for stream in &roster.streams {
        streams
            .entry(stream.stream.clone())
            .or_insert_with(|| start_of(stream));
    }
    OwnerProgress {
        creation_id: roster.creation_id.clone(),
        generation: roster.generation.clone(),
        streams,
    }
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
    let creation = staged_creation(store, database_id, owner, &selected.latest.creation_id).await?;
    let runtime = store.db_ops().native_runtime();
    let heads = runtime
        .stream_head_rows()
        .await
        .map_err(|error| error.to_string())?;
    let floor = native_positions(&selected.manifest, &selected.roster, owner, &heads)?
        .iter()
        .map(|position| position.time)
        .max()
        .unwrap_or(0)
        .max(creation.header().time_ms);
    runtime
        .adopt_restored_snapshot(None)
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
