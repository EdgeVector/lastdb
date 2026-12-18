//! Restore a personal database when the original writer and its journals are gone.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use lastdb_api::cli::cloud::CloudRestoredDatabase;
use lastdb_cloud_api::scalar::AccountId;
use mutation_log::DatabaseId;
use relay_protocol::r2_sync::{owner_locator, LatestSnapshot, SnapshotCursor};

use super::tail::{self, DevRestoredTail};
use super::{install, DevRestorePermit, DevRestoredBase, SnapshotScope};
use crate::host::{owned, Host};
use crate::log_sync::direct_r2::{DirectRead, NavigationCache};
use crate::profile::endpoints::Environment;

const READ_ORIGIN: &str = "https://sync-dev.lastdb.com";

/// Read the one private DEV database derived from the phrase. The caller must
/// own the lock on a fresh, unpublished home containing the matching identity.
/// Persist the returned progress before publishing that home.
///
/// # Errors
/// Rejects unverified identity or metadata, unusable data, deferred replay,
/// transport failures and an inconsistent or changing snapshot or roster.
pub async fn restore_dev_owner(
    home: &Path,
    seed: &[u8; 32],
    account: AccountId,
) -> Result<(DevRestoredTail, CloudRestoredDatabase), String> {
    let scope = SnapshotScope::from_seed(seed);
    let id = crate::personal_identity::database_id(seed);
    let database = DatabaseId::from_hex(&id).map_err(|_| "invalid personal database id")?;
    let permit = DevRestorePermit::new(
        Environment::Dev,
        account,
        scope.owner(),
        &owner_locator(seed),
        database,
        READ_ORIGIN,
    )?;
    let (mut base, latest, snapshot) = install(home, &scope, &permit, true).await?;
    let reader = permit.reader()?;
    let host = Host::boot_for_restore(home).await?;
    let result = discover(&host, &mut base, &reader, seed).await;
    let closed = host.shutdown_databases().await;
    let counts = result?;
    closed?;
    confirm_metadata(home, &base, &latest, &reader, &scope).await?;
    let report = CloudRestoredDatabase {
        database: id,
        devices: base.roster.streams.len() as u64,
        through: counts.through,
        replayed: counts.entries,
        snapshot: Some(snapshot),
    };
    let restored = DevRestoredTail {
        base,
        applied_files: counts.files,
        requests: counts.requests,
    };
    Ok((restored, report))
}

#[derive(Default)]
struct Counts {
    files: u64,
    entries: u64,
    through: u64,
    requests: u64,
}

// A missing key ends just this stream for the round. Only a whole round
// of uncached misses can end discovery. Never probe past a missing index.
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
    // Each GET has a separate timeout. A continuously advancing writer
    // must not keep a restore running forever without a terminal boundary.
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

async fn confirm_metadata(
    home: &Path,
    base: &DevRestoredBase,
    latest: &LatestSnapshot,
    reader: &DirectRead,
    scope: &SnapshotScope<'_>,
) -> Result<(), String> {
    let inventory = scope
        .discover(reader)
        .await?
        .ok_or("direct R2 inventory disappeared")?;
    let id = base.database.to_hex();
    if !matches!(inventory.databases.as_slice(), [entry] if entry.database_id == id
        && entry.creation_id == base.progress.creation_id)
    {
        return Err("direct R2 inventory changed during recovery".into());
    }
    let key = owned::content_encryption_key(scope.seed, &id)?;
    let mut cache = NavigationCache::new(
        scope.locator.clone(),
        id,
        base.progress.creation_id.clone(),
        base.progress.generation.clone(),
        Duration::ZERO,
    )
    .with_floor(&home.join("direct-r2-progress.json"));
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
