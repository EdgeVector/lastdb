//! Select authenticated snapshot metadata for a public reader (no owner seed).

use cloud_log_storage::{
    open_object, snapshot_file_id, verify_metadata, DirectSnapshotManifest, ObjectKey,
    StreamRegistry,
};
use mutation_log::NodeKey;
use relay_protocol::MANIFEST_LIMIT;

use super::link::PublicLink;
use crate::log_sync::direct_r2::{lookup, DirectRead, Fetch};
pub(super) use crate::log_sync::personal::direct_snapshot::SelectedSnapshot;

/// Resolve latest, manifest and roster for the link's database.
///
/// # Errors
/// Refuses missing/invalid navigation, wrong owner signatures, or a scope mismatch.
pub(super) async fn select(
    read: &DirectRead,
    link: &PublicLink,
) -> Result<Option<SelectedSnapshot>, String> {
    let id = &link.database_id;
    let key = &*link.content_key;
    let latest_path = ObjectKey::latest(&link.locator, id)?;
    let Fetch::Found(raw) = read.get(&latest_path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let latest = lookup::latest(&raw.bytes, &latest_path, key, &link.owner)?;
    latest.validate()?;
    let max = usize::try_from(latest.manifest_bytes)
        .ok()
        .filter(|bytes| (*bytes as u64) <= MANIFEST_LIMIT)
        .ok_or("direct R2 latest names an oversized manifest")?;
    let manifest_path =
        ObjectKey::snapshot_manifest(&link.locator, id, &latest.generation, &latest.manifest_id)?;
    let Fetch::Found(data) = read.get(&manifest_path, max).await? else {
        return Err("direct R2 latest names a missing manifest".into());
    };
    latest.verify_manifest_bytes(&data.bytes)?;
    let plain = open_object(&manifest_path, key, &data.bytes)
        .map_err(|_| "cannot open direct R2 snapshot manifest")?;
    let manifest: DirectSnapshotManifest = verify_metadata(&manifest_path, &link.owner, &plain)
        .map_err(|_| "invalid direct R2 snapshot manifest signature")?;
    latest.verify_manifest_identity(&manifest)?;
    validate_native(&manifest)?;
    let streams_path = ObjectKey::streams(&link.locator, id)?;
    let Fetch::Found(roster_raw) = read.get(&streams_path, MANIFEST_LIMIT as usize).await? else {
        return Err("direct R2 snapshot has no signed stream registry".into());
    };
    let roster = lookup::roster(&roster_raw.bytes, &streams_path, key, &link.owner)?;
    if roster.creation_id != latest.creation_id {
        return Err("direct R2 roster creation differs from the snapshot".into());
    }
    check_roster(&manifest, &roster, link.owner_node()?)?;
    Ok(Some(SelectedSnapshot {
        latest,
        manifest,
        roster,
        latest_etag: raw.etag,
    }))
}

/// Fetch only the authenticated writer roster (no snapshot required).
///
/// # Errors
/// Refuses a missing or invalid streams object.
pub(super) async fn roster(read: &DirectRead, link: &PublicLink) -> Result<StreamRegistry, String> {
    let path = ObjectKey::streams(&link.locator, &link.database_id)?;
    let Fetch::Found(raw) = read.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Err("direct R2 has no authenticated stream roster".into());
    };
    let roster = lookup::roster(&raw.bytes, &path, &link.content_key, &link.owner)?;
    roster.validate()?;
    // Members register their own streams beside the owner's.
    if !roster
        .streams
        .iter()
        .any(|stream| stream.signer == link.owner_hex)
    {
        return Err("direct R2 public roster has no owner stream".into());
    }
    Ok(roster)
}

pub(super) fn file_object(
    link: &PublicLink,
    generation: &str,
    file: &relay_protocol::SnapshotFileEntry,
) -> Result<ObjectKey, String> {
    let digest = relay_protocol::decode_hex32(&file.blob_id)
        .ok_or("invalid direct R2 snapshot file checksum")?;
    ObjectKey::snapshot_file(
        &link.locator,
        &link.database_id,
        generation,
        &snapshot_file_id(&link.content_key, &digest),
    )
}

fn validate_native(manifest: &DirectSnapshotManifest) -> Result<(), String> {
    if manifest.files.len() > relay_protocol::MAX_MANIFEST_FILES {
        return Err("a direct R2 snapshot lists too many files".into());
    }
    if manifest
        .files
        .iter()
        .any(|file| !disk_format::layout::is_snapshot_native_path(&file.path))
    {
        return Err("a direct R2 snapshot lists a file that is not native".into());
    }
    let mut paths = std::collections::BTreeSet::new();
    for file in &manifest.files {
        if !paths.insert(file.path.as_str()) {
            return Err("a snapshot lists an unexpected or repeated file".into());
        }
    }
    let complete = disk_format::layout::SNAPSHOT_REQUIRED_FILES
        .iter()
        .all(|required| paths.contains(required));
    if complete {
        Ok(())
    } else {
        Err("a snapshot lacks native database metadata".into())
    }
}

fn check_roster(
    manifest: &DirectSnapshotManifest,
    roster: &StreamRegistry,
    owner: NodeKey,
) -> Result<(), String> {
    roster.validate()?;
    let owner = owner.to_hex();
    if roster.creation_id != manifest.creation_id
        || roster.generation != manifest.generation
        || roster.revision < manifest.roster_revision
        || !roster.streams.iter().any(|stream| stream.signer == owner)
    {
        return Err("direct R2 snapshot and signed owner stream registry disagree".into());
    }
    if roster.revision == manifest.roster_revision {
        return manifest.validate_capture(roster);
    }
    let mut at_cut = roster.clone();
    at_cut.revision = manifest.roster_revision;
    at_cut.streams.retain(|stream| {
        manifest
            .cursors
            .iter()
            .any(|row| row.stream == stream.stream)
    });
    manifest.validate_capture(&at_cut)
}
