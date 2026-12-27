//! One read-only sync turn for a public direct-R2 share.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cloud_log_storage::{SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX};

use super::apply;
use super::grant;
use super::link::PublicLink;
use super::select;
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::{
    dev_read_origin, paths, DirectRead, NavigationCache, OwnerProgress,
};
use crate::log_sync::personal::{held_creation, turn_lock, Ctx, SyncDatabase, TurnOutcome};

const METADATA: Duration = Duration::from_secs(10 * 60);

/// Result of one public-reader turn for the spawn loop.
pub(in crate::log_sync) struct TurnResult {
    pub outcome: TurnOutcome,
}

/// Run one bounded read-only turn. Never enrolls or writes to R2.
///
/// Streams are caught up before the public-grant check so an offline
/// replica can pick up a renewed `any -> read` grant. App reads still go
/// through admission on the folded grant book.
///
/// # Errors
/// Refuses inconsistent local state, missing public grant after catch-up, or
/// unverified data.
pub(in crate::log_sync) async fn step(
    host: &Host,
    database_id: &str,
) -> Result<TurnResult, String> {
    let link = PublicLink::from_registry(host, database_id)?;
    let lock = turn_lock(&host.home, database_id);
    let _guard = lock.lock().await;
    let database = host
        .databases
        .find(database_id)
        .ok_or("direct R2 public database is not open")?
        .map_err(|_| "direct R2 public database is not serving")?;
    if !host.databases.is_serving(&database) || !matches!(&database.keys, KeySource::Link { .. }) {
        return Err("direct R2 public turn requires a received share database".into());
    }
    let creation = held_creation(host, &database)
        .await?
        .ok_or("direct R2 public reader must learn creation first")?;
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation)?),
    };
    if ctx.owner_hex != link.owner_hex {
        return Err("direct R2 public turn owner disagrees with the share link".into());
    }
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, database_id, personal)?;
    let cursor_file = paths::journals(&host.home, database_id, personal).cursor_file;
    let mut progress = load_or_seed(&cursor_file, &ctx)?;
    let origin = dev_read_origin()?;
    let read = DirectRead::new(&origin)?;
    let roster = refresh_roster(&read, &link, &mut progress, &cursor_file).await?;
    // Catch up first so an expired local grant can pick up a renewal, then
    // require the resulting book before treating the turn as authorized.
    let mut catch =
        apply::catch_up_streams(&ctx, &link, &read, &roster, &mut progress, &cursor_file).await?;
    if grant::require_public_read(&ctx.store).await.is_err() {
        catch_up_until_public(&link, &ctx, &mut progress, &cursor_file).await?;
        catch.received = true;
    }
    Ok(TurnResult {
        outcome: TurnOutcome {
            received: catch.received,
            shared: true,
            ..TurnOutcome::default()
        },
    })
}

/// Catch up available bundles for a held join until the public grant is
/// in force or the reader is idle.
///
/// # Errors
/// Transport failures, or the grant still missing after the available tail.
pub(super) async fn catch_up_until_public(
    link: &PublicLink,
    ctx: &Ctx<'_>,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
) -> Result<(), String> {
    if grant::require_public_read(&ctx.store).await.is_ok() {
        return Ok(());
    }
    let origin = dev_read_origin()?;
    let read = DirectRead::new(&origin)?;
    let mut stalled = 0u8;
    for _ in 0..64 {
        let roster = refresh_roster(&read, link, progress, cursor_file).await?;
        let catch =
            apply::catch_up_streams(ctx, link, &read, &roster, progress, cursor_file).await?;
        if grant::require_public_read(&ctx.store).await.is_ok() {
            return Ok(());
        }
        if catch.received {
            stalled = 0;
            continue;
        }
        if catch.blocked {
            stalled = stalled.saturating_add(1);
            if stalled < 2 {
                continue;
            }
        }
        break;
    }
    grant::require_public_read(&ctx.store).await
}

async fn refresh_roster(
    read: &DirectRead,
    link: &PublicLink,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
) -> Result<StreamRegistry, String> {
    if progress.generation.is_empty() {
        let roster = select::roster(read, link).await?;
        if roster.creation_id != progress.creation_id {
            return Err("direct R2 public roster creation disagrees with local progress".into());
        }
        progress.generation = roster.generation.clone();
        for stream in &roster.streams {
            progress
                .streams
                .entry(stream.stream.clone())
                .or_insert_with(|| SnapshotCursor {
                    stream: stream.stream.clone(),
                    next_bundle_index: FIRST_BUNDLE_INDEX,
                    next_mutation_seq: stream.first_mutation_seq,
                    last_entry_id: None,
                });
        }
        progress.persist(cursor_file)?;
        return Ok(roster);
    }
    let mut navigation = NavigationCache::new(
        link.locator.clone(),
        link.database_id.clone(),
        progress.creation_id.clone(),
        progress.generation.clone(),
        METADATA,
    )
    .with_floor(cursor_file);
    navigation
        .refresh(read, &link.content_key, &link.owner, true)
        .await?;
    let held = navigation
        .current()
        .ok_or("direct R2 public navigation has no verified roster")?;
    for stream in &held.roster.streams {
        progress
            .streams
            .entry(stream.stream.clone())
            .or_insert_with(|| SnapshotCursor {
                stream: stream.stream.clone(),
                next_bundle_index: FIRST_BUNDLE_INDEX,
                next_mutation_seq: stream.first_mutation_seq,
                last_entry_id: None,
            });
    }
    Ok(held.roster.clone())
}

fn load_or_seed(path: &Path, ctx: &Ctx<'_>) -> Result<OwnerProgress, String> {
    if path.exists() {
        return OwnerProgress::load(path);
    }
    Ok(OwnerProgress {
        creation_id: ctx.creation_entry_id.to_hex(),
        generation: String::new(),
        streams: BTreeMap::new(),
    })
}
