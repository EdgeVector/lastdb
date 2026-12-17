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
            cursor.next_bundle_index != relay_protocol::r2_sync::FIRST_BUNDLE_INDEX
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
        let path =
            ObjectKey::snapshot_manifest(&self.locator, id, &manifest.generation, &manifest_id)?;
        let bytes = self.write_metadata(&path, &key, manifest)?;
        let latest = LatestSnapshot {
            creation_id: manifest.creation_id.clone(),
            generation: manifest.generation.clone(),
            revision: manifest.revision,
            manifest_id,
            manifest_sha256: hex_lower(&Sha256::digest(&bytes)),
            manifest_bytes: bytes.len() as u64,
        };
        let latest_path = ObjectKey::latest(&self.locator, id)?;
        let latest_bytes = self.write_metadata(&latest_path, &key, &latest)?;
        Ok(PreparedSnapshot {
            manifest_object: (path, bytes),
            latest_object: (latest_path, latest_bytes),
        })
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

/// Restartable, bounded genesis upload plan. Keep it until the disposable proof finishes.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct DevGenesisJournal {
    owner: String,
    database_id: String,
    creation_id: String,
    generation: String,
    uploads: Vec<GenesisUpload>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct GenesisUpload {
    target: relay_protocol::r2_sync::WriteTarget,
    upload_id: String,
    blob_id: String,
    sealed: Vec<u8>,
}

// Narrow fixture limit, not the normal snapshot file limit.
const GENESIS_LIMIT: usize = 4 * 1024 * 1024;

impl DevGenesisJournal {
    /// Stage an exact create-only publication sequence from a previously verified native cut.
    /// Pass an exclusive scratch journal path. On restart, use the same path and identity.
    ///
    /// # Errors
    /// Refuses a mismatched scope, oversized fixture or unavailable journal.
    pub fn stage(
        path: &std::path::Path,
        seed: &[u8; 32],
        database_id: &str,
        captured: &CapturedOwnerSnapshot,
        roster: &StreamRegistry,
    ) -> Result<Self, String> {
        use relay_protocol::r2_sync::WriteTarget;
        let scope = SnapshotScope::from_seed(seed);
        let manifest = captured.manifest();
        if let Some(existing) = Self::load(path)? {
            if existing.owner != scope.locator
                || existing.database_id != database_id
                || existing.creation_id != manifest.creation_id
                || existing.generation != manifest.generation
            {
                return Err("direct R2 genesis journal names a different scope".into());
            }
            return Ok(existing);
        }
        if manifest.files.len() > 32
            || manifest
                .files
                .iter()
                .map(|file| file.bytes)
                .try_fold(0_u64, u64::checked_add)
                .is_none_or(|total| total > GENESIS_LIMIT as u64)
        {
            return Err("direct R2 genesis fixture exceeds its snapshot bound".into());
        }
        let owned = OwnedDatabase {
            database_id: database_id.to_owned(),
            creation_id: manifest.creation_id.clone(),
        };
        let genesis = scope.prepare_genesis(&owned, captured, roster)?;
        let generation = manifest.generation.clone();
        let mut uploads = Vec::new();
        let mut staged = std::collections::BTreeSet::new();
        let mut stage = |target: WriteTarget, object: (ObjectKey, Vec<u8>)| {
            if target.key(&scope.locator)? != object.0 {
                return Err("direct R2 genesis object has the wrong path".to_owned());
            }
            if !staged.insert(object.0.as_str().to_owned()) {
                return Ok(());
            }
            uploads.push(GenesisUpload {
                target,
                upload_id: hex_lower(&rand::random::<[u8; 32]>()),
                blob_id: hex_lower(&Sha256::digest(&object.1)),
                sealed: object.1,
            });
            Ok(())
        };
        for file in &manifest.files {
            let object = scope.prepare_file(database_id, &generation, captured.cut(), file)?;
            stage(
                WriteTarget::SnapshotFile {
                    database_id: database_id.to_owned(),
                    generation: generation.clone(),
                    file_id: final_id(&object.0)?,
                },
                object,
            )?;
        }
        stage(
            WriteTarget::Manifest {
                database_id: database_id.to_owned(),
                generation: generation.clone(),
                manifest_id: final_id(&genesis.snapshot.manifest_object.0)?,
            },
            genesis.snapshot.manifest_object,
        )?;
        stage(
            WriteTarget::Streams {
                database_id: database_id.to_owned(),
            },
            genesis.streams,
        )?;
        stage(
            WriteTarget::Latest {
                database_id: database_id.to_owned(),
            },
            genesis.snapshot.latest_object,
        )?;
        stage(WriteTarget::Inventory, genesis.owner_inventory)?;
        let journal = Self {
            owner: scope.locator,
            database_id: database_id.to_owned(),
            creation_id: manifest.creation_id.clone(),
            generation,
            uploads,
        };
        let stage_id = hex_lower(&rand::random::<[u8; 32]>());
        if !crate::log_sync::direct_r2::persist_new(path, &stage_id, &journal)? {
            return Err("direct R2 genesis journal appeared concurrently; reopen it".into());
        }
        Ok(journal)
    }

    /// Load previous ciphertext and exact IDs after a restart; never re-encrypt a pending write.
    ///
    /// # Errors
    /// Refuses an oversized or unreadable local journal.
    pub fn load(path: &std::path::Path) -> Result<Option<Self>, String> {
        use std::io::Read;
        let file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("cannot open direct R2 genesis journal".into()),
        };
        let mut bytes = Vec::new();
        let limit = 6 * GENESIS_LIMIT;
        file.take((limit + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read direct R2 genesis journal")?;
        if bytes.len() > limit {
            return Err("direct R2 genesis journal exceeds its size bound".into());
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "direct R2 genesis journal is malformed".into())
    }

    /// Confirm one upload at a time: files, manifest, streams, latest, then inventory.
    /// A failure preserves all ID/byte pairs so the next run can reconcile exactly.
    ///
    /// # Errors
    /// Refuses inconsistent scope, order, or bytes, and stops at the first unsettled lease.
    pub async fn publish(
        &self,
        writer: &crate::log_sync::direct_r2::DirectWriter,
    ) -> Result<(), String> {
        use relay_protocol::r2_sync::{WriteCondition, WriteTarget};
        if writer.owner_locator() != self.owner || !(5..=36).contains(&self.uploads.len()) {
            return Err("direct R2 genesis journal has an inconsistent owner or count".into());
        }
        let cutoff = self.uploads.len() - 4;
        for (index, upload) in self.uploads.iter().enumerate() {
            let in_scope = match (&upload.target, index.checked_sub(cutoff)) {
                (WriteTarget::SnapshotFile { generation, .. }, None)
                | (WriteTarget::Manifest { generation, .. }, Some(0)) => {
                    generation == &self.generation
                }
                (WriteTarget::Streams { .. }, Some(1))
                | (WriteTarget::Latest { .. }, Some(2))
                | (WriteTarget::Inventory, Some(3)) => true,
                _ => false,
            };
            if !in_scope
                || upload
                    .target
                    .database_id()
                    .is_some_and(|id| id != self.database_id)
                || !relay_protocol::is_hex64(&upload.upload_id)
                || upload.sealed.is_empty()
                || hex_lower(&Sha256::digest(&upload.sealed)) != upload.blob_id
            {
                return Err("direct R2 genesis journal failed validation".into());
            }
            upload.target.key(&self.owner)?;
        }
        for upload in &self.uploads {
            writer
                .put_exact(
                    upload.target.clone(),
                    WriteCondition::CreateOnly,
                    &upload.upload_id,
                    &upload.sealed,
                )
                .await?
                .into_receipt()?;
        }
        Ok(())
    }
}

fn final_id(key: &ObjectKey) -> Result<String, String> {
    key.as_str()
        .rsplit('/')
        .next()
        .map(str::to_owned)
        .ok_or_else(|| "missing direct R2 snapshot object ID".into())
}

/// Capture and stage an existing disposable native host without starting a sync loop.
/// The caller provides its qualified initial roster and exclusive fixture paths.
///
/// # Errors
/// Refuses an unready host, missing native signed creation, or invalid baseline.
pub async fn stage_dev_native_genesis(
    host: &crate::host::Host,
    database_id: &str,
    roster: &StreamRegistry,
    paths: &crate::log_sync::direct_r2::DevPaths,
    genesis_journal: &std::path::Path,
) -> Result<DevGenesisJournal, String> {
    use crate::log_sync::personal::direct_capture::capture_owner_snapshot;
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    let owner = relay_protocol::r2_sync::owner_locator(&seed);
    let database = host
        .databases
        .find(database_id)
        .ok_or("direct R2 genesis database is not open")?
        .map_err(|_| "direct R2 genesis database is unavailable")?;
    let creation = crate::database_creation::persisted(&database.store)
        .await?
        .ok_or("direct R2 genesis requires native saved creation before capture")?;
    if creation.id().to_hex() != roster.creation_id {
        return Err("direct R2 genesis roster names another creation".into());
    }
    if let Some(held) = DevGenesisJournal::load(genesis_journal)? {
        if held.owner == owner
            && held.database_id == database_id
            && held.creation_id == roster.creation_id
            && held.generation == roster.generation
        {
            return Ok(held);
        }
        return Err("direct R2 genesis journal belongs to another fixture".into());
    }
    let capture = capture_owner_snapshot(
        host,
        database_id,
        roster,
        &paths.cursor_file,
        &paths.bundle_journal,
        1,
    )
    .await?
    .ok_or("direct R2 genesis native cut is not ready")?;
    DevGenesisJournal::stage(genesis_journal, &seed, database_id, &capture, roster)
}

/// Build and verify a real local fixture baseline with no provider client.
/// The caller owns a fresh, private directory and can explicitly publish later.
///
/// # Errors
/// Refuses nonempty directories, missing native creation or unverified snapshots.
pub async fn stage_dev_genesis_fixture(root: &std::path::Path) -> Result<String, String> {
    use crate::log_sync::direct_r2::{DevPaths, OwnerProgress};
    use relay_protocol::r2_sync::RegisteredStream;
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    if !root.is_absolute()
        || root
            .read_dir()
            .map_err(|_| "cannot inspect fixture root")?
            .next()
            .is_some()
    {
        return Err("direct R2 genesis fixture needs a fresh absolute directory".into());
    }
    // A generated proof identity can never select a pre-existing provider account.
    let seed = zeroize::Zeroizing::new(rand::random::<[u8; 32]>());
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join(crate::host::IDENTITY_KEY_FILE))
        .and_then(|mut file| file.write_all(seed.as_ref()).and_then(|()| file.sync_all()))
        .map_err(|_| "cannot stage fixture identity")?;
    let host = crate::host::Host::boot_for_restore(root).await?;
    let result: Result<String, String> = async {
        let id = host.owned.default_id();
        let db = host
            .databases
            .find(id)
            .ok_or("direct R2 genesis fixture database missing")?
            .map_err(|_| "direct R2 genesis fixture database not available")?;
        let creation = crate::log_sync::personal::database::held_creation(&host, &db)
            .await?
            .ok_or("direct R2 genesis fixture has no signed creation")?;
        crate::log_sync::personal::cited::keep_creation(&db.store, &creation).await?;
        let author = crate::database_author::of(root, id)
            .ok_or("direct R2 genesis fixture has no native author")?;
        let identity = author.identity();
        let creation_id = creation.id().to_hex();
        let generation = hex_lower(&rand::random::<[u8; 32]>());
        let roster = StreamRegistry {
            creation_id: creation_id.clone(),
            generation: generation.clone(),
            revision: 1,
            streams: vec![RegisteredStream {
                signer: identity.signer.to_hex(),
                stream: identity.stream.to_hex(),
                // A brand-new native author's first sequence when no predecessor exists.
                first_mutation_seq: 1,
            }],
        };
        let paths = DevPaths {
            bundle_journal: root.join("direct-r2-bundle.json"),
            cursor_file: root.join("direct-r2-progress.json"),
            metadata_journal: root.join("direct-r2-metadata.json"),
        };
        OwnerProgress {
            creation_id,
            generation,
            streams: Default::default(),
        }
        .persist(&paths.cursor_file)?;
        let journal = root.join("direct-r2-genesis.json");
        stage_dev_native_genesis(&host, id, &roster, &paths, &journal).await?;
        let replay = DevGenesisJournal::load(&journal)?
            .ok_or("direct R2 genesis fixture did not persist its journal")?;
        if replay.database_id != id {
            return Err("direct R2 genesis fixture journal identity changed".into());
        }
        Ok(id.to_owned())
    }
    .await;
    let shutdown = host.shutdown_databases().await;
    let database = result?;
    shutdown?;
    Ok(database)
}
