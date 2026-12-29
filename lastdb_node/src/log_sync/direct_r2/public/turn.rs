//! One read-only sync turn for a public direct-R2 share.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cloud_log_storage::StreamRegistry;

use super::grant::require_public_read;
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::reader::{self, snapshot, StreamOutcome, Until};
use crate::log_sync::direct_r2::share::DirectLink;
use crate::log_sync::direct_r2::{paths, read_origin, DirectRead, NavigationCache, OwnerProgress};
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
    let link = DirectLink::from_registry(host, database_id)?;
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
    let read = DirectRead::new(&read_origin()?)?;
    let mut progress = load_or_start(&cursor_file, &ctx, &link, &read).await?;
    let roster = refresh_roster(&read, &link, &progress, &cursor_file).await?;
    // Catch up first so an expired local grant can pick up a renewal, then
    // require the resulting book before treating the turn as authorized.
    let source = link.source(&read);
    let pass = reader::read_pass(
        &ctx,
        &source,
        &roster,
        &mut progress,
        Some(&cursor_file),
        |_| true,
    )
    .await;
    let mut received = pass
        .reads
        .iter()
        .any(|(_, read)| read.state == StreamOutcome::Advanced);
    if require_public_read(&ctx.store).await.is_err() {
        catch_up_until_public(&ctx, &link, &read, &mut progress, &cursor_file).await?;
        received = true;
    }
    if let Some(error) = pass.failed {
        return Err(error);
    }
    Ok(TurnResult {
        outcome: TurnOutcome {
            received,
            shared: true,
            ..TurnOutcome::default()
        },
    })
}

/// Read on until the public grant is in force or no writer has a further file.
///
/// # Errors
/// Transport failures, or the grant still missing after the available tail.
pub(in crate::log_sync::direct_r2) async fn catch_up_until_public(
    ctx: &Ctx<'_>,
    link: &DirectLink,
    read: &DirectRead,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
) -> Result<(), String> {
    let source = link.source(read);
    // A blocked file can depend on a writer that registered after the first look.
    for _ in 0..2 {
        let roster = refresh_roster(read, link, progress, cursor_file).await?;
        let journal = Some(cursor_file);
        let end = reader::catch_up(ctx, &source, &roster, progress, journal, Until::PublicRead);
        if !end.await?.blocked {
            break;
        }
    }
    require_public_read(&ctx.store).await
}

async fn refresh_roster(
    read: &DirectRead,
    link: &DirectLink,
    progress: &OwnerProgress,
    cursor_file: &Path,
) -> Result<StreamRegistry, String> {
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
    navigation
        .current()
        .map(|held| held.roster.clone())
        .ok_or_else(|| "direct R2 public navigation has no verified roster".into())
}

/// The saved position, or the first file of every writer for a store that came from a relay.
async fn load_or_start(
    path: &Path,
    ctx: &Ctx<'_>,
    link: &DirectLink,
    read: &DirectRead,
) -> Result<OwnerProgress, String> {
    if path.exists() {
        let held = OwnerProgress::load(path)?;
        if !held.generation.is_empty() {
            return Ok(held);
        }
    }
    let (roster, _) = snapshot::roster(&link.source(read), &link.database_id, &link.owner).await?;
    if roster.creation_id != ctx.creation_entry_id.to_hex() {
        return Err("direct R2 public roster belongs to another creation".into());
    }
    let progress = snapshot::progress(&roster, &[]);
    progress.persist(path)?;
    Ok(progress)
}
