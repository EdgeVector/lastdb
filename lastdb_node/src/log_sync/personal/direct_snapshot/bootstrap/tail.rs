//! Replay a disposable DEV restore to writer-proven positions before home publication.

use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::{BundleCursor, DecodedBundle, SnapshotCursor, StreamRegistry};
use mutation_log::{EntryId, NodeKey, SignedEntry, StreamId, StreamKind};
use zeroize::Zeroizing;

use super::{restore_dev_base, DevRestorePermit, DevRestoredBase};
use crate::host::Host;
use crate::log_sync::direct_r2::{DirectRead, OwnerProgress};
use crate::log_sync::personal::{incoming, restore, Ctx, SyncDatabase};
use crate::log_sync::relay::RelayClient;

const MAX_FILES: u64 = 64;
const MAX_REQUESTS: u64 = 128;
const MAX_STREAMS: usize = 8;

/// Snapshot and complete, checked tails in an unpublished disposable home.
pub struct DevRestoredTail {
    pub base: DevRestoredBase,
    pub applied_files: u64,
    pub requests: u64,
}

/// Recover a runner-created fresh staging home through exact positions supplied by the
/// disposable DEV writers (not an R2 head object). Return only once every position is
/// durably present and each next file is confirmed missing. The caller owns the final rename.
///
/// # Errors
/// Refuses an out-of-scope target, a gap before a known endpoint, an unsupported or
/// unresolved mutation, a transport failure, and requests beyond the fixed DEV budget.
pub async fn restore_dev_through(
    home: &Path,
    seed: &[u8; 32],
    permit: &DevRestorePermit,
    through: &OwnerProgress,
) -> Result<DevRestoredTail, String> {
    let mut base = restore_dev_base(home, seed, permit).await?;
    let files = validate_goal(&base.progress, through)?;
    let reader = permit.reader()?;
    let host = Host::boot_for_restore(home).await?;
    let result = replay_open_home(&host, &mut base, &reader, through).await;
    let closed = host.shutdown_databases().await;
    let requests = result?;
    closed?;
    Ok(DevRestoredTail {
        base,
        applied_files: files,
        requests,
    })
}

fn validate_goal(base: &OwnerProgress, target: &OwnerProgress) -> Result<u64, String> {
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
    Ok(files)
}

pub(super) async fn context<'a>(host: &'a Host, base: &DevRestoredBase) -> Result<Ctx<'a>, String> {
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
    })
}

async fn replay_open_home(
    host: &Host,
    base: &mut DevRestoredBase,
    reader: &DirectRead,
    through: &OwnerProgress,
) -> Result<u64, String> {
    let ctx = context(host, base).await?;
    let id = base.database.to_hex();
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let key = crate::host::owned::content_encryption_key(&seed, &id)?;
    let driver = Reader {
        reader,
        roster: &base.roster,
        owner: cloud_log_storage::owner_locator(&seed),
        key: &key,
    };
    let requests = driver.replay(&ctx, &mut base.progress, through).await?;
    verify_native_end(&ctx, &base.roster, through).await?;
    Ok(requests)
}

struct Reader<'a> {
    reader: &'a DirectRead,
    roster: &'a StreamRegistry,
    owner: String,
    key: &'a [u8; 32],
}

impl Reader<'_> {
    async fn replay(
        &self,
        ctx: &Ctx<'_>,
        progress: &mut OwnerProgress,
        through: &OwnerProgress,
    ) -> Result<u64, String> {
        let mut requests = 0;
        let mut stalled_rounds = 0;
        loop {
            let mut pending = false;
            let mut advanced = false;
            for stream in &self.roster.streams {
                let current = progress
                    .streams
                    .get(&stream.stream)
                    .ok_or("missing DEV restore cursor")?;
                let goal = through
                    .streams
                    .get(&stream.stream)
                    .ok_or("missing DEV restore goal")?;
                if current == goal {
                    continue;
                }
                pending = true;
                if requests == MAX_REQUESTS {
                    return Err("the direct R2 DEV restore exhausted its request budget".into());
                }
                requests += 1;
                let cursor = cursor_for(ctx, stream, current)?;
                let Some(next) = self.one(ctx, cursor, goal).await? else {
                    continue;
                };
                progress.streams.insert(stream.stream.clone(), next);
                advanced = true;
            }
            if !pending {
                return self.confirm_end(ctx, progress, requests).await;
            }
            if advanced {
                stalled_rounds = 0;
            } else {
                stalled_rounds += 1;
                if stalled_rounds == 2 {
                    return Err(
                        "a direct R2 tail mutation remained deferred; home was not published"
                            .into(),
                    );
                }
            }
        }
    }

    // Writer positions bound the replay. Only an uncached 404 for each
    // next physical file proves the isolated writers actually stopped there.
    async fn confirm_end(
        &self,
        ctx: &Ctx<'_>,
        progress: &OwnerProgress,
        mut requests: u64,
    ) -> Result<u64, String> {
        for stream in &self.roster.streams {
            if requests == MAX_REQUESTS {
                return Err("no request budget for the DEV restore boundary".into());
            }
            let current = progress
                .streams
                .get(&stream.stream)
                .ok_or("missing terminal DEV restore cursor")?;
            let cursor = cursor_for(ctx, stream, current)?;
            requests += 1;
            if self
                .reader
                .poll_bundle(&self.owner, &self.roster.generation, self.key, cursor)
                .await?
                .is_some()
            {
                return Err("unexpected file beyond the verified DEV restore goal".into());
            }
        }
        Ok(requests)
    }

    async fn one(
        &self,
        ctx: &Ctx<'_>,
        cursor: BundleCursor,
        goal: &SnapshotCursor,
    ) -> Result<Option<SnapshotCursor>, String> {
        let file = self
            .reader
            .poll_bundle(&self.owner, &self.roster.generation, self.key, cursor)
            .await?
            .ok_or("a required direct R2 file is missing before the verified DEV restore goal")?;
        let reported = SnapshotCursor::after_applied_bundle(&file);
        let stop = reported.next_bundle_index == goal.next_bundle_index;
        if reported.next_bundle_index.get() > goal.next_bundle_index.get()
            || reported.next_mutation_seq > goal.next_mutation_seq
            || (stop != (reported.next_mutation_seq == goal.next_mutation_seq))
            || (stop && reported != *goal)
        {
            return Err("direct R2 tail disagrees with the exact DEV restore goal".into());
        }
        apply_file(ctx, &file).await
    }
}

pub(super) async fn apply_file(
    ctx: &Ctx<'_>,
    file: &DecodedBundle,
) -> Result<Option<SnapshotCursor>, String> {
    // Owner direct mutations may name B2 attachments. Proposals and other
    // stream kinds stay out of the disposable DEV restore proof.
    if file.entries.iter().any(|entry| {
        !matches!(entry, SignedEntry::Data { body, .. }
                if body.stream == StreamKind::Direct && body.incorporated_from.is_none())
    }) {
        return Err(
            "direct R2 DEV restore permits only owner mutations without borrowed proposals".into(),
        );
    }
    // Staging homes are not marked direct-R2 until publication, so Host::relay_base_url
    // and the ordinary database relay lookup stay empty. Use the enrolled DEV API.
    let relay = crate::log_sync::database_attachment_relay_url(ctx.host, &ctx.database_id)
        .or_else(|| {
            let url = crate::profile::endpoints::cloud_api_url_for(
                crate::profile::endpoints::Environment::Dev,
            );
            let trimmed = url.trim().trim_end_matches('/');
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        })
        .ok_or("direct R2 restore needs the enrolled DEV attachment relay")?;
    let client = RelayClient::for_host(ctx.host, &relay)?;
    let applied = incoming::direct::apply_direct_bundle(ctx, &client, file).await?;
    if let Some(next) = applied {
        if next != file.next() {
            return Err("native replay confirmed a different direct R2 cursor".into());
        }
        Ok(Some(SnapshotCursor::after_applied_bundle(file)))
    } else {
        Ok(None)
    }
}

pub(super) fn cursor_for(
    ctx: &Ctx<'_>,
    registered: &cloud_log_storage::RegisteredStream,
    held: &SnapshotCursor,
) -> Result<BundleCursor, String> {
    let signer = NodeKey::from_hex(&registered.signer).map_err(|_| "invalid DEV restore signer")?;
    let stream = StreamId::from_hex(&held.stream).map_err(|_| "invalid DEV restore stream")?;
    if signer != ctx.owner_key() || held.stream != registered.stream {
        return Err("a direct R2 restore cursor does not name a verified owner stream".into());
    }
    let previous = held
        .last_entry_id
        .as_deref()
        .map(EntryId::from_hex)
        .transpose()
        .map_err(|_| "invalid DEV restore predecessor")?
        .unwrap_or(EntryId::ZERO);
    Ok(BundleCursor {
        database: ctx.database,
        signer,
        stream,
        next_bundle_index: held.next_bundle_index,
        next_mutation_seq: held.next_mutation_seq,
        previous,
    })
}

pub(super) async fn verify_native_end(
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
            (None, None) if expected.next_mutation_seq == 1 => {}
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
