//! One turn of a received database, and the read of its log until this node may read it.

use std::path::Path;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use cloud_log_storage::StreamRegistry;
use fold_db::fold_db_core::FoldDB;
use zeroize::Zeroizing;

use crate::host::Host;
use crate::log_sync::direct_r2::reader::{self, Until};
use crate::log_sync::direct_r2::share::DirectLink;
use crate::log_sync::direct_r2::{member_driver, DirectRead, NavigationCache, OwnerProgress};
use crate::log_sync::personal::{held, Ctx, TurnOutcome};

const METADATA: Duration = Duration::from_secs(10 * 60);
/// How long one turn goes on while it finds files to read or to send.
const STRETCH: Duration = Duration::from_secs(5);
const NO_GRANT: &str = "waiting for a grant: this node may not read the database";

/// Sync one open database as its member, with the driver that the supervisor uses.
///
/// # Errors
/// Refuses inconsistent local state, unverified data, a missing grant and transport failures.
pub(in crate::log_sync) async fn step(
    host: &Host,
    database_id: &str,
) -> Result<TurnOutcome, String> {
    let link = DirectLink::from_registry(host, database_id)?;
    let signing_key = SigningKey::from_bytes(&Zeroizing::new(host.keypair.secret_key_bytes()));
    let mut driver = member_driver::open(
        host,
        &link.attachment_relay,
        database_id,
        host.owned.default_id(),
        &signing_key,
    )
    .await?;
    let started = Instant::now();
    let mut received = false;
    loop {
        let step = driver.step(host, false).await?;
        if step.clone_conflict {
            return Err("Direct R2 writer stream conflict. Staged writes are preserved.".into());
        }
        received |= step.bundles > 0;
        if step.bundles == 0 || started.elapsed() >= STRETCH {
            break;
        }
    }
    let database = host
        .databases
        .get(database_id)
        .ok_or("the received database is not open")?;
    if !may_read(host, database_id, &database.store).await? {
        return Err(NO_GRANT.into());
    }
    Ok(TurnOutcome {
        received,
        shared: true,
        ..TurnOutcome::default()
    })
}

/// Whether the grants in `store` let this node read the database now.
pub(in crate::log_sync::direct_r2) async fn may_read(
    host: &Host,
    database_id: &str,
    store: &FoldDB,
) -> Result<bool, String> {
    Ok(held(host, database_id, store).await?.0.read)
}

/// Read on until this node may read the database or no writer has a further file.
///
/// # Errors
/// Transport failures, or the grant still missing after the available tail.
pub(in crate::log_sync::direct_r2) async fn catch_up_until_read(
    ctx: &Ctx<'_>,
    link: &DirectLink,
    read: &DirectRead,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
) -> Result<(), String> {
    read_on(ctx, link, read, progress, cursor_file, Until::Read).await?;
    if may_read(ctx.host, &ctx.database_id, &ctx.store).await? {
        Ok(())
    } else {
        Err(NO_GRANT.into())
    }
}

/// Read the other writers until `until`.
///
/// # Errors
/// Transport and verification failures.
pub(in crate::log_sync) async fn read_on(
    ctx: &Ctx<'_>,
    link: &DirectLink,
    read: &DirectRead,
    progress: &mut OwnerProgress,
    cursor_file: &Path,
    until: Until,
) -> Result<(), String> {
    let source = link.source(read);
    // A blocked file can depend on a writer that registered after the first look.
    for _ in 0..2 {
        let roster = refresh_roster(read, link, progress, cursor_file).await?;
        let journal = Some(cursor_file);
        let end = reader::catch_up(ctx, &source, &roster, progress, journal, until);
        if !end.await?.blocked {
            break;
        }
    }
    Ok(())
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
        .ok_or_else(|| "direct R2 navigation has no verified roster".into())
}
