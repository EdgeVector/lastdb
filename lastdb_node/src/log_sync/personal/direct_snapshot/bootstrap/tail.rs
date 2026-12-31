//! Replay a disposable DEV restore to writer-proven positions before home publication.

use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::StreamRegistry;
use mutation_log::EntryId;

use super::{restore_dev_base, DevRestorePermit, DevRestoredBase};
use crate::host::Host;
use crate::log_sync::direct_r2::reader::{self, Source, Until};
use crate::log_sync::direct_r2::{DirectRead, OwnerProgress};
use crate::log_sync::personal::direct_turn::hold_position;
use crate::log_sync::personal::{hold, restore, Ctx, SyncDatabase};

const MAX_FILES: u64 = 64;
const MAX_STREAMS: usize = 8;

/// Snapshot and complete, checked tails in an unpublished disposable home.
pub struct DevRestoredTail {
    pub base: DevRestoredBase,
    pub applied_files: u64,
    pub requests: u64,
}

/// What a replay read after the snapshot.
#[derive(Default)]
pub(super) struct Counts {
    pub files: u64,
    pub entries: u64,
    pub through: u64,
    pub requests: u64,
}

/// Recover a runner-created fresh staging home through exact positions supplied by the
/// disposable DEV writers (not an R2 head object). Return only once every position is
/// durably present and each next file is confirmed missing. The caller owns the final rename.
///
/// # Errors
/// Refuses an out-of-scope target, a tail that ends anywhere but at the known endpoint, an
/// unresolved mutation and a transport failure.
pub async fn restore_dev_through(
    home: &Path,
    seed: &[u8; 32],
    permit: &DevRestorePermit,
    through: &OwnerProgress,
) -> Result<DevRestoredTail, String> {
    let mut base = restore_dev_base(home, seed, permit).await?;
    validate_goal(&base.progress, through)?;
    let reader = permit.reader()?;
    let host = Host::boot_for_restore(home).await?;
    let result = replay(&host, &mut base, &reader, seed).await;
    let closed = host.shutdown_databases().await;
    let counts = result?;
    closed?;
    if base.progress.streams != through.streams {
        return Err("direct R2 tail disagrees with the exact DEV restore goal".into());
    }
    Ok(DevRestoredTail {
        base,
        applied_files: counts.files,
        requests: counts.requests,
    })
}

/// Read every writer of an adopted database to its end.
pub(super) async fn replay(
    host: &Host,
    base: &mut DevRestoredBase,
    read: &DirectRead,
    seed: &[u8; 32],
) -> Result<Counts, String> {
    let ctx = context(host, base).await?;
    // A writer that registered after the snapshot has no cursor in it.
    for stream in &base.roster.streams {
        hold_position(&ctx, &mut base.progress, stream, None).await?;
    }
    if base.roster.streams.is_empty()
        || base.progress.streams.len() != base.roster.streams.len()
        || base.progress.streams.contains_key(&ctx.device_hex)
    {
        return Err("invalid owner roster or reused recovery device stream".into());
    }
    let key = crate::host::owned::content_encryption_key(seed, &base.database.to_hex())?;
    let prefix = base.progress.prefix.clone();
    let source = Source {
        read,
        locator: &cloud_log_storage::owner_locator(seed),
        prefix: prefix.as_deref(),
        key: &key,
        attachment_relay: &attachment_relay(&ctx)?,
    };
    let start = base.progress.streams.clone();
    let progress = &mut base.progress;
    let end = reader::catch_up(&ctx, &source, &base.roster, progress, None, Until::End).await?;
    if end.blocked {
        let held = hold::held(&ctx).await?;
        return Err(held.first().map_or_else(
            || "direct R2 restore cannot resolve a blocked mutation".to_owned(),
            |held| {
                format!(
                    "Upgrade LastDB, then restore again: the log has {}",
                    held.what()
                )
            },
        ));
    }
    verify_native_end(&ctx, &base.roster, &base.progress).await?;
    let mut counts = Counts {
        requests: end.requests,
        ..Counts::default()
    };
    for (id, cursor) in &base.progress.streams {
        let Some(from) = start.get(id).filter(|from| *from != cursor) else {
            continue;
        };
        counts.files += cursor.next_bundle_index.get() - from.next_bundle_index.get();
        counts.entries += cursor.next_mutation_seq - from.next_mutation_seq;
        counts.through = counts.through.max(cursor.next_mutation_seq - 1);
    }
    Ok(counts)
}

/// Staging homes are not marked direct-R2 until publication, so the ordinary database relay
/// lookup is empty. Use the enrolled cloud API.
fn attachment_relay(ctx: &Ctx<'_>) -> Result<String, String> {
    crate::log_sync::attachment_relay_url(ctx.host)
        .or_else(|| crate::cloud::direct_sync_relay(&ctx.host.home))
        .ok_or_else(|| "direct R2 restore needs the enrolled attachment relay".into())
}

fn validate_goal(base: &OwnerProgress, target: &OwnerProgress) -> Result<(), String> {
    if base.creation_id != target.creation_id
        || base.generation != target.generation
        || base.streams.len() != target.streams.len()
        || base.streams.len() > MAX_STREAMS
    {
        return Err(
            "the DEV restore goal does not name exactly the selected creation and streams".into(),
        );
    }
    let mut files = 0_u64;
    for (name, start) in &base.streams {
        let goal = target
            .streams
            .get(name)
            .ok_or("the DEV restore goal omits a stream")?;
        let count = goal
            .next_bundle_index
            .get()
            .checked_sub(start.next_bundle_index.get())
            .ok_or("the DEV restore goal regresses a snapshot file index")?;
        let mutations = goal
            .next_mutation_seq
            .checked_sub(start.next_mutation_seq)
            .ok_or("the DEV restore goal regresses a snapshot mutation")?;
        if &goal.stream != name || mutations < count || (count == 0 && goal != start) {
            return Err("the DEV restore goal disagrees with the signed snapshot cursor".into());
        }
        if count != 0 {
            let hash = goal
                .last_entry_id
                .as_deref()
                .ok_or("an advanced DEV goal needs a predecessor hash")?;
            if EntryId::from_hex(hash).is_err() {
                return Err("the DEV restore goal has an invalid predecessor hash".into());
            }
        }
        files = files
            .checked_add(count)
            .ok_or("DEV restore file budget overflow")?;
    }
    if files == 0 || files > MAX_FILES {
        return Err("the DEV restore proof requires at least one and at most 64 tail files".into());
    }
    Ok(())
}

async fn context<'a>(host: &'a Host, base: &DevRestoredBase) -> Result<Ctx<'a>, String> {
    let id = base.database.to_hex();
    let database = restore::opened(host, &id).await?;
    let creation = crate::log_sync::personal::cited::creation(&database.store)
        .await?
        .ok_or("direct R2 adoption lost the signed creation")?;
    if creation.id().to_hex() != base.progress.creation_id
        || creation.header().database_id != base.database
    {
        return Err("the adopted database disagrees with the verified DEV goal".into());
    }
    Ok(Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation)?),
        log: None,
    })
}

async fn verify_native_end(
    ctx: &Ctx<'_>,
    roster: &StreamRegistry,
    goal: &OwnerProgress,
) -> Result<(), String> {
    let names: Vec<_> = roster
        .streams
        .iter()
        .map(|stream| format!("{}:{}", stream.signer, stream.stream))
        .collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| error.to_string())?;
    if heads.len() != roster.streams.len() {
        return Err("incomplete native head readback for direct R2 recovery".into());
    }
    for (stream, head) in roster.streams.iter().zip(heads) {
        let expected = goal
            .streams
            .get(&stream.stream)
            .ok_or("missing DEV verified end cursor")?;
        match (head, &expected.last_entry_id) {
            (None, None) if expected.next_mutation_seq == stream.first_mutation_seq => {}
            (Some(head), Some(hash))
                if !head.paused
                    && head.hash == *hash
                    && head.seq.checked_add(1) == Some(expected.next_mutation_seq) => {}
            _ => {
                return Err(
                    "the native store did not durably reach the verified direct R2 goal".into(),
                )
            }
        }
    }
    Ok(())
}
