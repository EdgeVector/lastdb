//! Construct signed snapshot publication objects from a frozen native cut.

use super::{db_key, hex_lower, native, native_positions, validate_native, SnapshotScope};
use super::{DirectSnapshotManifest, LatestSnapshot, ObjectKey, OwnedDatabase, OwnerInventory};
use super::{SelectedSnapshot, StreamRegistry};
use crate::log_sync::personal::direct_capture::CapturedOwnerSnapshot;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use relay_protocol::SnapshotFileEntry;
use sha2::{Digest, Sha256};

pub(in crate::log_sync) struct PreparedSnapshot {
    pub manifest_object: (ObjectKey, Vec<u8>),
    pub latest_object: (ObjectKey, Vec<u8>),
}

pub(in crate::log_sync) struct PreparedGenesis {
    pub streams: (ObjectKey, Vec<u8>),
    pub snapshot: PreparedSnapshot,
    pub owner_inventory: (ObjectKey, Vec<u8>),
}

pub(in crate::log_sync) fn inventory(
    cut: &DatabaseSnapshot,
) -> Result<Vec<SnapshotFileEntry>, String> {
    native::inventory(cut)
}

impl SnapshotScope<'_> {
    /// Prepare inventory bytes from authenticated owned-database inputs. CAS is the caller's job.
    pub(in crate::log_sync) fn prepare_inventory(
        &self,
        inventory: &OwnerInventory,
    ) -> Result<(ObjectKey, Vec<u8>), String> {
        inventory.validate()?;
        let path = ObjectKey::owner_inventory(&self.locator)?;
        let bytes = self.write_metadata(&path, self.seed, inventory)?;
        Ok((path, bytes))
    }

    /// Prepare the discovery and navigation metadata of one new disposable owner database.
    /// Confirm snapshot files and the manifest before publishing latest. Publish inventory last,
    /// after both navigation objects are confirmed. Stage these exact bytes before any upload.
    pub(in crate::log_sync) fn prepare_genesis(
        &self,
        owned: &OwnedDatabase,
        captured: &CapturedOwnerSnapshot,
        roster: &StreamRegistry,
    ) -> Result<PreparedGenesis, String> {
        roster.validate()?;
        if roster.revision != 1 || roster.streams.is_empty() {
            return Err("direct R2 genesis requires an initial nonempty writer registry".into());
        }
        let manifest = captured.manifest();
        if manifest.cursors.iter().any(|cursor| {
            cursor.next_bundle_index != cloud_log_storage::FIRST_BUNDLE_INDEX
                || cursor.last_entry_id.is_some()
        }) {
            return Err("direct R2 genesis refuses a cut with published bundles".into());
        }
        let snapshot = self.prepare(owned, captured, roster, None, |_, _, _| false)?;
        let key = db_key(self.seed, &owned.database_id)?;
        let streams = ObjectKey::streams(&self.locator, &owned.database_id)?;
        let streams_bytes = self.write_metadata(&streams, &key, roster)?;
        let owner_inventory = self.prepare_inventory(&OwnerInventory {
            revision: 1,
            databases: vec![owned.clone()],
        })?;
        Ok(PreparedGenesis {
            streams: (streams, streams_bytes),
            snapshot,
            owner_inventory,
        })
    }

    /// Prepare a snapshot from a complete native cut. The caller supplies signed ancestry
    /// evidence for a newer cut, then confirms files, uploads the immutable manifest, and CASes latest.
    pub(in crate::log_sync) fn prepare(
        &self,
        owned: &OwnedDatabase,
        captured: &CapturedOwnerSnapshot,
        roster: &StreamRegistry,
        previous: Option<&SelectedSnapshot>,
        is_ancestor: impl Fn(&str, &str, &str) -> bool,
    ) -> Result<PreparedSnapshot, String> {
        let (path, bytes, latest) =
            self.prepare_cut(owned, captured, roster, previous, is_ancestor)?;
        let id = &owned.database_id;
        let key = db_key(self.seed, id)?;
        let latest_path = ObjectKey::latest(&self.locator, id)?;
        let latest_bytes = self.write_metadata(&latest_path, &key, &latest)?;
        Ok(PreparedSnapshot {
            manifest_object: (path, bytes),
            latest_object: (latest_path, latest_bytes),
        })
    }

    /// Produce the immutable manifest and its identity. The normal device
    /// reports only this cut. Publication of discovery files belongs to the service.
    pub(super) fn prepare_cut(
        &self,
        owned: &OwnedDatabase,
        captured: &CapturedOwnerSnapshot,
        roster: &StreamRegistry,
        previous: Option<&SelectedSnapshot>,
        is_ancestor: impl Fn(&str, &str, &str) -> bool,
    ) -> Result<(ObjectKey, Vec<u8>, LatestSnapshot), String> {
        let manifest = captured.manifest();
        manifest.validate_capture(roster)?;
        validate_native(manifest)?;
        if manifest.creation_id != owned.creation_id {
            return Err("direct R2 manifest differs from the database creation".into());
        }
        native_positions(manifest, roster, self.owner(), &captured.cut().heads)?;
        if let Some(previous) = previous {
            verify_replacement(&previous.manifest, manifest, is_ancestor)?;
        }
        let revision = previous.map_or(0, |prior| prior.latest.revision);
        if revision.checked_add(1) != Some(manifest.revision) {
            return Err("direct R2 snapshot revision does not follow selected latest".into());
        }
        let id = &owned.database_id;
        let key = db_key(self.seed, id)?;
        let manifest_id = hex_lower(&rand::random::<[u8; 32]>());
        let path = crate::log_sync::direct_r2::paths::manifest_key(
            &self.locator,
            id,
            &manifest.generation,
            &manifest_id,
            self.prefix(),
        )?;
        let bytes = self.write_metadata(&path, &key, manifest)?;
        let latest = LatestSnapshot {
            creation_id: manifest.creation_id.clone(),
            generation: manifest.generation.clone(),
            revision: manifest.revision,
            manifest_id,
            manifest_sha256: hex_lower(&Sha256::digest(&bytes)),
            manifest_bytes: bytes.len() as u64,
        };
        Ok((path, bytes, latest))
    }
}

fn verify_replacement(
    previous: &DirectSnapshotManifest,
    next: &DirectSnapshotManifest,
    is_ancestor: impl Fn(&str, &str, &str) -> bool,
) -> Result<(), String> {
    if previous.creation_id != next.creation_id
        || previous.generation != next.generation
        || previous.roster_revision > next.roster_revision
    {
        return Err("direct R2 snapshot replacement needs a verified generation handoff".into());
    }
    for old in &previous.cursors {
        let current = next
            .cursors
            .iter()
            .find(|candidate| candidate.stream == old.stream)
            .ok_or("direct R2 snapshot replacement omitted a stream")?;
        if current.next_bundle_index.get() < old.next_bundle_index.get()
            || current.next_mutation_seq < old.next_mutation_seq
        {
            return Err("direct R2 snapshot replacement regressed its predecessor".into());
        }
        if current.next_bundle_index == old.next_bundle_index
            || current.next_mutation_seq == old.next_mutation_seq
        {
            if current != old {
                return Err("direct R2 snapshot pivots one cursor without the other".into());
            }
        } else if let Some(old_hash) = &old.last_entry_id {
            let proven = current
                .last_entry_id
                .as_deref()
                .is_some_and(|hash| is_ancestor(&old.stream, old_hash, hash));
            if !proven {
                return Err(
                    "direct R2 snapshot advancement needs verified prior-cut ancestry".into(),
                );
            }
        }
    }
    Ok(())
}
