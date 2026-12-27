//! One read-only sync turn for a public direct-R2 share.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cloud_log_storage::{BundleCursor, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX};
use mutation_log::{EntryId, NodeKey, StreamId};

use super::grant;
use super::link::PublicLink;
use super::select;
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::metrics::{record, Event};
use crate::log_sync::direct_r2::{
    dev_read_origin, paths, DirectRead, NavigationCache, OwnerProgress,
};
use crate::log_sync::personal::incoming;
use crate::log_sync::personal::{held_creation, turn_lock, Ctx, SyncDatabase, TurnOutcome};
use crate::log_sync::relay::RelayClient;

const METADATA: Duration = Duration::from_secs(10 * 60);

/// Result of one public-reader turn for the spawn loop.
pub(in crate::log_sync) struct TurnResult {
    pub outcome: TurnOutcome,
}

/// Run one bounded read-only turn. Never enrolls or writes to R2.
///
/// # Errors
/// Refuses inconsistent local state, missing public grant, or unverified data.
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
    grant::require_public_read(&ctx.store).await?;
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, database_id, personal)?;
    let cursor_file = paths::journals(&host.home, database_id, personal).cursor_file;
    let mut progress = load_or_seed(&cursor_file, &ctx)?;
    let origin = dev_read_origin()?;
    let read = DirectRead::new(&origin)?;
    let roster = refresh_roster(&read, &link, &mut progress, &cursor_file).await?;
    let client = RelayClient::for_host(host, &link.attachment_relay)?;
    let mut received = false;
    for stream in &roster.streams {
        if stream.signer != link.owner_hex {
            continue;
        }
        let cursor = cursor_of(&ctx, &progress, stream)?;
        let Some(file) = read
            .poll_bundle(&link.locator, &roster.generation, &link.content_key, cursor)
            .await?
        else {
            continue;
        };
        match incoming::direct::apply_direct_bundle(&ctx, &client, &file).await? {
            Some(next) => {
                save_progress(&mut progress, &cursor_file, next)?;
                record(Event::Applied);
                received = true;
            }
            None => {
                return Err(
                    "direct R2 public replay blocked with the file cursor preserved".into(),
                );
            }
        }
    }
    grant::require_public_read(&ctx.store).await?;
    Ok(TurnResult {
        outcome: TurnOutcome {
            received,
            shared: true,
            ..TurnOutcome::default()
        },
    })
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

fn cursor_of(
    ctx: &Ctx<'_>,
    progress: &OwnerProgress,
    stream: &cloud_log_storage::RegisteredStream,
) -> Result<BundleCursor, String> {
    if stream.signer != ctx.owner_hex {
        return Err("direct R2 public roster has another signer".into());
    }
    let signer = NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?;
    let stream_id = StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?;
    let (file, mutation, previous) = match progress.streams.get(&stream.stream) {
        Some(held) if held.stream == stream.stream => (
            held.next_bundle_index,
            held.next_mutation_seq,
            match &held.last_entry_id {
                Some(id) => EntryId::from_hex(id).map_err(|_| "bad direct R2 saved predecessor")?,
                None => EntryId::from_bytes([0; 32]),
            },
        ),
        Some(_) => return Err("direct R2 saved cursor names the wrong stream".into()),
        None => (
            FIRST_BUNDLE_INDEX,
            stream.first_mutation_seq,
            EntryId::from_bytes([0; 32]),
        ),
    };
    Ok(BundleCursor {
        database: ctx.database,
        signer,
        stream: stream_id,
        next_bundle_index: file,
        next_mutation_seq: mutation,
        previous,
    })
}

fn save_progress(
    progress: &mut OwnerProgress,
    path: &Path,
    next: BundleCursor,
) -> Result<(), String> {
    let mut updated = progress.clone();
    let stream = next.stream.to_hex();
    updated.streams.insert(
        stream.clone(),
        SnapshotCursor {
            stream,
            next_bundle_index: next.next_bundle_index,
            next_mutation_seq: next.next_mutation_seq,
            last_entry_id: Some(next.previous.to_hex()),
        },
    );
    updated.persist(path)?;
    *progress = updated;
    Ok(())
}
