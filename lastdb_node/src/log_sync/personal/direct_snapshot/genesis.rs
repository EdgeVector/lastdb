//! Stage a bounded initial snapshot for a disposable owner database.
use super::{hex_lower, ObjectKey, OwnedDatabase, SnapshotScope, StreamRegistry};
use crate::log_sync::personal::direct_capture::CapturedOwnerSnapshot;
use sha2::{Digest, Sha256};
mod publication;
mod qualification;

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
    target: cloud_log_storage::WriteTarget,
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
        use cloud_log_storage::WriteTarget;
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

    async fn verified_creation(
        &self,
        host: &crate::host::Host,
        scope: &SnapshotScope<'_>,
    ) -> Result<mutation_log::SignedEntry, String> {
        let owned = OwnedDatabase {
            database_id: self.database_id.clone(),
            creation_id: self.creation_id.clone(),
        };
        let store = host
            .default_store()
            .map_err(|_| "missing fixture database")?;
        scope.verify_staged_creation(&owned, &store).await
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
    let owner = cloud_log_storage::owner_locator(&seed);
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
pub(crate) async fn stage_dev_genesis_fixture(
    root: &std::path::Path,
    write_record: impl std::ops::AsyncFnOnce(&crate::host::Host) -> Result<(), String>,
) -> Result<(String, crate::host::HomeLock), String> {
    use crate::log_sync::direct_r2::{DevPaths, OwnerProgress};
    use cloud_log_storage::RegisteredStream;
    use os_compat::unix::fs::{OpenOptionsExt, PermissionsExt};
    use std::io::Write;
    let meta = root
        .symlink_metadata()
        .map_err(|_| "cannot inspect fixture directory")?;
    if !meta.is_dir()
        || meta.permissions().mode() & 0o077 != 0
        || !root.is_absolute()
        || root
            .read_dir()
            .map_err(|_| "cannot inspect fixture root")?
            .next()
            .is_some()
    {
        return Err("direct R2 genesis fixture needs a fresh private absolute directory".into());
    }
    let lock = crate::host::lock_home(root)?;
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
            prefix: None,
            prefix_epoch: 0,
            streams: std::collections::BTreeMap::new(),
            ends: std::collections::BTreeMap::new(),
        }
        .persist(&paths.cursor_file)?;
        let journal = root.join("direct-r2-genesis.json");
        stage_dev_native_genesis(&host, id, &roster, &paths, &journal).await?;
        let replay = DevGenesisJournal::load(&journal)?
            .ok_or("direct R2 genesis fixture did not persist its journal")?;
        if replay.database_id != id {
            return Err("direct R2 genesis fixture journal identity changed".into());
        }
        write_record(&host).await?;
        stage_first_record(&host, id, &roster, &paths).await?;
        qualification::retain_outbox(root)?;
        replay.verify_fixture(root, &seed, &roster)?;
        replay.save_scope(root, &seed)?;
        Ok(id.to_owned())
    }
    .await;
    let shutdown = host.shutdown_databases().await;
    let database = result?;
    shutdown?;
    Ok((database, lock))
}

/// The offline synthesizer needs the binding without access to the seed or
/// encrypted journal. Keep this locator in private scratch, out of CI logs.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct FixtureScope<'a> {
    account_id: String,
    signer: String,
    owner_locator: String,
    database: &'a str,
    creation_id: &'a str,
}

async fn stage_first_record(
    host: &crate::host::Host,
    id: &str,
    roster: &StreamRegistry,
    paths: &crate::log_sync::direct_r2::DevPaths,
) -> Result<(), String> {
    let bundle =
        crate::log_sync::direct_r2::stage_dev_first_bundle(host, id, roster, paths).await?;
    let next = bundle.decoded.next();
    if next.next_bundle_index.get() != 2 || next.next_mutation_seq <= 2 {
        return Err(
            "offline fixture did not separate the file index from native edit sequence".into(),
        );
    }
    Ok(())
}
