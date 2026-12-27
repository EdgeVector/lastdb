//! Restore every owned database listed in the signed owner inventory.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use cloud_log_storage::{owner_locator, LatestSnapshot, OwnedDatabase, SnapshotCursor};
use lastdb_api::cli::cloud::{CloudRestoredDatabase, CloudRestoredSnapshot};
use lastdb_cloud_api::scalar::AccountId;
use mutation_log::DatabaseId;

use super::tail::{self, DevRestoredTail};
use super::{
    adopt, progress_of, verify_identity_file, DevRestoredBase, SelectedSnapshot, SnapshotScope,
};
use crate::host::{owned, Host};
use crate::log_sync::direct_r2::{dev_read_origin, DirectRead, NavigationCache};
use crate::log_sync::personal::restore;

/// Read every private DEV database listed in the owner inventory. The caller
/// must own the lock on a fresh, unpublished home containing the matching identity.
/// Persist each returned progress before publishing that home.
///
/// # Errors
/// Rejects unverified identity or metadata, unusable data, deferred replay,
/// transport failures and an inconsistent or changing snapshot or roster.
pub async fn restore_dev_owner(
    home: &Path,
    seed: &[u8; 32],
    account: AccountId,
) -> Result<(Vec<DevRestoredTail>, Vec<CloudRestoredDatabase>), String> {
    restore_owner(home, seed, account, None).await
}

/// Restore into a fresh home from the read origin supplied by one embedded node.
#[cfg(feature = "embedded")]
pub(crate) async fn restore_dev_owner_from(
    home: &Path,
    seed: &[u8; 32],
    account: AccountId,
    origin: &str,
) -> Result<(Vec<DevRestoredTail>, Vec<CloudRestoredDatabase>), String> {
    restore_owner(home, seed, account, Some(origin)).await
}

async fn restore_owner(
    home: &Path,
    seed: &[u8; 32],
    account: AccountId,
    origin: Option<&str>,
) -> Result<(Vec<DevRestoredTail>, Vec<CloudRestoredDatabase>), String> {
    let scope = SnapshotScope::from_seed(seed);
    let personal = crate::personal_identity::database_id(seed);
    let read_origin = match origin {
        Some(origin) => origin.to_owned(),
        None => dev_read_origin()?,
    };
    DirectRead::new(&read_origin)?;
    if portable_formats::recovery::account_id(scope.owner().as_bytes()) != account.as_str() {
        return Err("invalid disposable DEV direct R2 restore scope".into());
    }
    let reader = DirectRead::new(&read_origin)?;
    let inventory = scope
        .discover(&reader)
        .await?
        .ok_or("direct R2 owner inventory is missing")?;
    if inventory.databases.is_empty() || scope.directory.get() != Some(&true) {
        return Err("direct R2 DEV restore requires a service directory inventory".into());
    }
    if !inventory
        .databases
        .iter()
        .any(|row| row.database_id == personal)
    {
        return Err("direct R2 inventory omits the private default database".into());
    }
    restore::require_fresh(home)?;
    verify_identity_file(home, seed)?;
    let ids: Vec<String> = inventory
        .databases
        .iter()
        .map(|row| row.database_id.clone())
        .collect();
    owned::register_for_restore(home, seed, &ids, &BTreeMap::new())?;
    let staged = stage_owned_snapshots(home, &reader, &scope, &inventory.databases).await?;
    // One host adopts and replays every database. A host keeps the lock of each store
    // until it is dropped, so a second one cannot open this home beside it.
    let host = Host::boot_for_restore(home).await?;
    let result = replay_owned(&host, &scope, &reader, &staged).await;
    let closed = host.shutdown_databases().await;
    drop(host);
    let replayed = result?;
    closed?;
    let mut tails = Vec::new();
    let mut reports = Vec::new();
    for ((base, counts), (_, selected, snapshot)) in replayed.into_iter().zip(staged) {
        confirm_one(
            home,
            &base,
            &selected.latest,
            &reader,
            &scope,
            &inventory.databases,
        )
        .await?;
        reports.push(CloudRestoredDatabase {
            database: base.database.to_hex(),
            devices: base.roster.streams.len() as u64,
            through: counts.through,
            replayed: counts.entries,
            snapshot: Some(snapshot),
        });
        tails.push(DevRestoredTail {
            base,
            applied_files: counts.files,
            requests: counts.requests,
        });
    }
    confirm_inventory(&reader, &scope, &inventory.databases).await?;
    for tail in &tails {
        persist_progress(home, seed, &tail.base)?;
    }
    Ok((tails, reports))
}

/// Adopt every staged snapshot, then replay the bundles written after it.
async fn replay_owned(
    host: &Host,
    scope: &SnapshotScope<'_>,
    reader: &DirectRead,
    staged: &[(OwnedDatabase, SelectedSnapshot, CloudRestoredSnapshot)],
) -> Result<Vec<(DevRestoredBase, Counts)>, String> {
    let mut replayed = Vec::new();
    for (owned_db, selected, _) in staged {
        adopt(host, scope, owned_db, selected).await?;
        let mut base = DevRestoredBase {
            database: DatabaseId::from_hex(&owned_db.database_id)
                .map_err(|_| "invalid direct R2 database id")?,
            snapshot_revision: selected.latest.revision,
            progress: progress_of(selected)?,
            roster: selected.roster.clone(),
        };
        let counts = discover(host, &mut base, reader, scope.seed).await?;
        replayed.push((base, counts));
    }
    Ok(replayed)
}

async fn stage_owned_snapshots(
    home: &Path,
    reader: &DirectRead,
    scope: &SnapshotScope<'_>,
    databases: &[OwnedDatabase],
) -> Result<Vec<(OwnedDatabase, SelectedSnapshot, CloudRestoredSnapshot)>, String> {
    let mut staged = Vec::new();
    for owned_db in databases {
        let selected = scope
            .select(reader, owned_db, None)
            .await?
            .ok_or("owned DEV database has no verified direct R2 snapshot")?;
        let started = Instant::now();
        scope
            .stage(
                reader,
                owned_db,
                &selected,
                &owned::Tables::data_dir(home, &owned_db.database_id),
            )
            .await?;
        let snapshot = CloudRestoredSnapshot {
            seq: selected.latest.revision,
            files: selected.manifest.files.len() as u64,
            bytes: selected.manifest.files.iter().try_fold(0u64, |sum, file| {
                sum.checked_add(file.bytes)
                    .ok_or("direct R2 snapshot size overflow")
            })?,
            streams: selected.manifest.cursors.len() as u64,
            download_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        staged.push((owned_db.clone(), selected, snapshot));
    }
    Ok(staged)
}

fn persist_progress(home: &Path, seed: &[u8; 32], base: &DevRestoredBase) -> Result<(), String> {
    let personal = crate::personal_identity::database_id(seed);
    let id = base.database.to_hex();
    let path = if id == personal {
        home.join("direct-r2-progress.json")
    } else {
        let dir = home.join("direct-r2").join(&id);
        std::fs::create_dir_all(&dir)
            .map_err(|_| "cannot create direct R2 restore journal directory")?;
        dir.join("progress.json")
    };
    base.progress.persist(&path)
}

#[derive(Default)]
struct Counts {
    files: u64,
    entries: u64,
    through: u64,
    requests: u64,
}

async fn discover(
    host: &Host,
    base: &mut DevRestoredBase,
    reader: &DirectRead,
    seed: &[u8; 32],
) -> Result<Counts, String> {
    let ctx = tail::context(host, base).await?;
    if base.roster.streams.is_empty()
        || base.progress.streams.len() != base.roster.streams.len()
        || base.progress.streams.contains_key(&ctx.device_hex)
    {
        return Err("invalid owner roster or reused recovery device stream".into());
    }
    let key = owned::content_encryption_key(seed, &base.database.to_hex())?;
    let owner = owner_locator(seed);
    let mut counts = Counts::default();
    let mut stalled = false;
    let mut blocked = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let before = counts.files;
        for stream in &base.roster.streams {
            if Instant::now() >= deadline {
                return Err("direct R2 restore did not reach a stable tail in time".into());
            }
            let held = base
                .progress
                .streams
                .get_mut(&stream.stream)
                .ok_or("direct R2 restore cursor missing")?;
            let cursor = tail::cursor_for(&ctx, stream, held)?;
            counts.requests += 1;
            let Some(file) = reader
                .poll_bundle(&owner, &base.roster.generation, &key, cursor)
                .await?
            else {
                if blocked.contains_key(&stream.stream) {
                    return Err("a blocked direct R2 file disappeared during recovery".into());
                }
                continue;
            };
            let end = SnapshotCursor::after_applied_bundle(&file);
            if blocked
                .remove(&stream.stream)
                .is_some_and(|prior| prior != end)
            {
                return Err("a blocked direct R2 file changed during recovery".into());
            }
            let Some(next) = tail::apply_file(&ctx, &file).await? else {
                blocked.insert(stream.stream.clone(), end);
                continue;
            };
            counts.entries = counts
                .entries
                .checked_add(file.entries.len() as u64)
                .ok_or("direct R2 replay count overflow")?;
            counts.through = counts.through.max(next.next_mutation_seq - 1);
            counts.files += 1;
            *held = next;
        }
        if counts.files == before {
            if blocked.is_empty() {
                break;
            }
            if stalled {
                return Err("direct R2 restore cannot resolve a blocked mutation".into());
            }
        }
        stalled = counts.files == before;
    }
    tail::verify_native_end(&ctx, &base.roster, &base.progress).await?;
    Ok(counts)
}

async fn confirm_one(
    home: &Path,
    base: &DevRestoredBase,
    latest: &LatestSnapshot,
    reader: &DirectRead,
    scope: &SnapshotScope<'_>,
    inventory: &[OwnedDatabase],
) -> Result<(), String> {
    let id = base.database.to_hex();
    if !inventory
        .iter()
        .any(|row| row.database_id == id && row.creation_id == base.progress.creation_id)
    {
        return Err("direct R2 inventory lost a restored database".into());
    }
    let key = owned::content_encryption_key(scope.seed, &id)?;
    let personal = crate::personal_identity::database_id(scope.seed);
    let cursor = if id == personal {
        home.join("direct-r2-progress.json")
    } else {
        // The navigation floor writes its lock and state before progress is persisted.
        crate::log_sync::direct_r2::paths::ensure_dir(home, &id, &personal)?;
        home.join("direct-r2").join(&id).join("progress.json")
    };
    let mut cache = NavigationCache::new(
        owner_locator(scope.seed),
        id,
        base.progress.creation_id.clone(),
        base.progress.generation.clone(),
        Duration::ZERO,
    )
    .with_floor(&cursor);
    cache
        .refresh(reader, &key, &scope.signer.verifying_key(), true)
        .await?;
    let verified = cache.current().ok_or("direct R2 navigation unavailable")?;
    if !cache.uses_directory()
        || verified.latest.as_ref() != Some(latest)
        || verified.roster != base.roster
    {
        return Err("direct R2 snapshot or roster changed during recovery".into());
    }
    Ok(())
}

async fn confirm_inventory(
    reader: &DirectRead,
    scope: &SnapshotScope<'_>,
    expected: &[OwnedDatabase],
) -> Result<(), String> {
    let inventory = scope
        .discover(reader)
        .await?
        .ok_or("direct R2 inventory disappeared")?;
    if inventory.databases != expected {
        return Err("direct R2 inventory changed during recovery".into());
    }
    Ok(())
}
