//! Stage the first physical file for a disposable direct-R2 fixture.

use cloud_log_storage::{StreamRegistry, FIRST_BUNDLE_INDEX};
use mutation_log::EntryId;

use super::direct_turn::OwnerProgress;
use super::outgoing;
use super::{engine, Ctx, SyncDatabase};
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::reader::cursor_of;

/// Stage the first physical file from the native accepted spool of a disposable fixture.
/// This uses the same bundler as the writer, but neither requests a lease nor retires the spool.
/// Attachment bytes are uploaded later when the staged file is published.
///
/// # Errors
/// Refuses mismatched scope, a non-genesis device cursor, or an empty spool.
pub async fn stage_dev_first_bundle(
    host: &Host,
    database_id: &str,
    roster: &StreamRegistry,
    paths: &super::super::direct_r2::DevPaths,
) -> Result<super::super::direct_r2::PreparedBundle, String> {
    let lock = engine::turn_lock(&host.home, database_id);
    let _guard = lock.lock().await;
    let progress = OwnerProgress::load(&paths.cursor_file)?;
    let database = host
        .databases
        .find(database_id)
        .ok_or("direct R2 fixture database is not open")?
        .map_err(|_| "direct R2 fixture database is not available")?;
    if !host.databases.is_serving(&database)
        || database.is_shared()
        || !matches!(&database.keys, KeySource::SeedAndId)
    {
        return Err("direct R2 first bundle requires an isolated owner database".into());
    }
    let creation = crate::database_creation::persisted(&database.store)
        .await?
        .ok_or("direct R2 fixture needs a saved native creation")?;
    let ctx = Ctx {
        host,
        target: std::sync::Arc::new(SyncDatabase::of(host, &database, creation)?),
        log: None,
    };
    roster.validate()?;
    if roster.creation_id != ctx.creation_entry_id.to_hex()
        || roster.creation_id != progress.creation_id
        || roster.generation != progress.generation
    {
        return Err("direct R2 fixture differs from its verified baseline".into());
    }
    let stream = roster
        .streams
        .iter()
        .find(|stream| stream.stream == ctx.device_hex)
        .ok_or("direct R2 fixture did not register the native writer stream")?;
    let cursor = cursor_of(&ctx, &progress, stream)?;
    if cursor.next_bundle_index != FIRST_BUNDLE_INDEX
        || cursor.next_mutation_seq != stream.first_mutation_seq
        || cursor.previous != EntryId::from_bytes([0; 32])
        || ctx.own_head().await?.is_some()
    {
        return Err("direct R2 fixture is beyond the first publish boundary".into());
    }
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    let owner = cloud_log_storage::owner_locator(&seed);
    let key = crate::host::owned::content_encryption_key(&seed, database_id)?;
    outgoing::direct::stage_next(
        &ctx,
        cursor,
        0,
        &outgoing::direct::StageTarget {
            journal: &paths.bundle_journal,
            owner: &owner,
            prefix: None,
            generation: &roster.generation,
            read_key: &key,
        },
    )
    .await?
    .ok_or_else(|| "direct R2 fixture has no real accepted edits to stage".into())
}
