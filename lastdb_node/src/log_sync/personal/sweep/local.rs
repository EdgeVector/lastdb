//! Another owner can finish the cloud sweep before this device sees the
//! snapshot. Reconcile confirmed private upload copies on clean sync turns.
//! This path never requests a trim, a cloud deletion, or a new sync turn.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use mutation_log::{Operation, SnapshotBody};
use zeroize::Zeroizing;

use super::super::{
    attachment_cache,
    attachment_index::{Position, Source},
    attachment_links, file_store, snapshot_pending, snapshot_state, sweep_view,
};
use super::{
    known, lane, manifest_of, read_tail, snapshot_head, Ctx, RelayClient, RelayStream, Retirement,
    Seen, MAX_DROP_HEADS,
};

#[derive(Default)]
struct Progress {
    head: String,
    next: Option<file_store::Scan>,
    retry: bool,
    failed_until: Option<Instant>,
    failures: u32,
    deferred_at: Option<u64>,
}

#[derive(Clone, Hash, Eq, PartialEq)]
struct Scope {
    home: PathBuf,
    database: String,
    creation: String,
    relay: String,
}

// The normal sync turn already lists the snapshot stream. Process at most
// one bounded page per clean turn. A new head or process restart reopens
// the private directory. No timer or persistent scan cursor is required.
static SCANS: LazyLock<Mutex<HashMap<Scope, Progress>>> = LazyLock::new(Mutex::default);

fn take_page(scope: &Scope, head: &str, frontier: u64) -> Option<(Option<file_store::Scan>, bool)> {
    let mut scans = SCANS.lock().ok()?;
    if let Some(progress) = scans.get_mut(scope) {
        if progress.head == head {
            if let Some(until) = progress.failed_until {
                if Instant::now() < until {
                    return None;
                }
                progress.failed_until = None;
                return Some((None, false));
            }
            if progress.retry {
                progress.retry = false;
                progress.deferred_at = None;
                return Some((None, true));
            }
            if let Some(next) = progress.next.take() {
                return Some((Some(next), false));
            }
            // An old live row, uncommitted replay or a busy link can block a
            // valid candidate. Reconsider after the applied store advances.
            if progress.deferred_at.is_some_and(|at| at != frontier) {
                progress.deferred_at = None;
                return Some((None, false));
            }
            return None;
        }
    }
    if scans.len() >= 128 && !scans.contains_key(scope) {
        // Bound open descriptors. A displaced cursor restarts from the
        // beginning next time, with all evidence still present.
        if let Some(first) = scans.keys().next().cloned() {
            scans.remove(&first);
        }
    }
    scans.insert(
        scope.clone(),
        Progress {
            head: head.into(),
            ..Progress::default()
        },
    );
    Some((None, false))
}

pub(super) async fn after_sync(ctx: &Ctx<'_>, client: &RelayClient, streams: &[RelayStream]) {
    if !client.uses_named_files() || ctx.node_hex != ctx.owner_hex || !ctx.may(Operation::BlobDrop)
    {
        return;
    }
    let Some(listed) = streams
        .iter()
        .find(|s| s.is(&ctx.owner_hex, &ctx.snapshot_device_hex) && s.head_seq > 0)
    else {
        return;
    };
    let status = ctx.runtime.accepted_status();
    if status.head != status.acked
        || status.gap
        || status.snapshot_required
        || ctx.runtime.requires_recovery()
        || lane::busy_for(&lane::key_for(&ctx.host.home, &ctx.database_id))
        || snapshot_pending::Cache::new(ctx, client).is_pending()
    {
        return;
    }
    let scope = Scope {
        home: ctx.host.home.clone(),
        database: ctx.database_id.clone(),
        creation: ctx.creation_entry_id.to_hex(),
        relay: client.base.clone(),
    };
    let frontier = ctx.runtime.published_frontier();
    let Some((cursor, retrying)) = take_page(&scope, &listed.head_entry_id, frontier) else {
        return;
    };
    let result = process(ctx, client, listed, cursor).await;
    if let Ok(mut scans) = SCANS.lock() {
        if let Some(progress) = scans
            .get_mut(&scope)
            .filter(|p| p.head == listed.head_entry_id)
        {
            match result {
                Ok((next, deferred)) => {
                    progress.next = next;
                    if progress.next.is_none() {
                        progress.failures = 0;
                    }
                    if deferred {
                        progress.retry =
                            !retrying && progress.next.is_none() && progress.deferred_at.is_none();
                        progress.deferred_at.get_or_insert(frontier);
                    }
                }
                Err(_) => {
                    // A failed page consumed its cursor. Start over on a later
                    // ordinary turn, even if no new snapshot is published.
                    let delay = Duration::from_secs(10 << progress.failures);
                    progress.failures = (progress.failures + 1).min(5);
                    progress.failed_until = Some(Instant::now() + delay);
                }
            }
        }
    }
}

async fn process(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    listed: &RelayStream,
    cursor: Option<file_store::Scan>,
) -> Result<(Option<file_store::Scan>, bool), String> {
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    let creation = ctx.creation_entry_id.to_hex();
    let owner = ctx.owner_hex.clone();
    let device = ctx.identity.stream;
    let origin = known::origin(&client.base);
    let (mut uploads, unknown, next) = tokio::task::spawn_blocking(move || {
        let (names, next) = file_store::Scan::page(&snapshot_state::dir(&home, &db), cursor)?;
        let mut uploads = Vec::new();
        let mut unknown = BTreeSet::new();
        for name in names {
            match attachment_cache::confirmed_upload(&home, &db, &key, &creation, &name) {
                Ok(Some((source, entry))) => uploads.push((source, Some(entry))),
                Ok(None) => {
                    unknown.insert(name);
                }
                Err(_) => {} // Unreadable evidence never permits removal.
            }
        }
        if !unknown.is_empty() {
            let fallback = Legacy {
                home: &home,
                db: &db,
                key: &key,
                owner: &owner,
                device,
            };
            fallback.existing(&origin, &mut unknown, &mut uploads)?;
        }
        Ok::<_, String>((uploads, unknown, next))
    })
    .await
    .map_err(|_| "private attachment scan stopped")??;
    if !unknown.is_empty() {
        if let Some(own) = ctx.own_head().await? {
            let position = Position {
                signer: ctx.owner_hex.clone(),
                stream: ctx.device_hex.clone(),
                seq: own.seq,
            };
            if let Some((_, source)) = attachment_cache::by_position(
                &ctx.host.home,
                &ctx.database_id,
                ctx.sealer.content_key(),
                &position,
            )? {
                if source
                    .file_name
                    .as_ref()
                    .is_some_and(|name| unknown.contains(name))
                {
                    uploads.push((source, Some(own.hash)));
                }
            }
        }
    }
    if uploads.is_empty() {
        return Ok((next, false));
    }
    let streams = client.all_streams(&ctx.database_id).await?;
    if streams.len() > MAX_DROP_HEADS {
        return Ok((next, false));
    }
    let Some((head, snapshot)) = snapshot_head(ctx, client, &streams).await? else {
        return Ok((next, false));
    };
    if head.seq != listed.head_seq || head.entry_id.to_hex() != listed.head_entry_id {
        return Ok((next, false));
    }
    let known = known::known_checked(&ctx.host.home, &ctx.database_id)?;
    if let Some(saved) = known {
        if !known::same_relay(ctx, &client.base, saved.relay.as_deref())
            || saved.seq.is_some_and(|seq| seq > head.seq)
            || (saved.seq == Some(head.seq)
                && saved.manifest_blob_id.as_deref()
                    != Some(snapshot.manifest_blob_id.to_hex().as_str()))
        {
            return Ok((next, false));
        }
    }
    if let Some(mut local) = covered(ctx, &snapshot, uploads) {
        if bounded_tail(ctx, &streams, &snapshot) {
            verify(ctx, client, &streams, &head, &snapshot, &mut local).await?;
            return Ok((next, local.deferred()));
        }
    }
    Ok((next, false))
}

// A pre-upgrade home did not write reverse hints. Probe only positions
// still named by an installed authenticated index or an existing stream
// frontier. Never walk history or accept a local status file as proof.
struct Legacy<'a> {
    home: &'a Path,
    db: &'a str,
    key: &'a [u8; 32],
    owner: &'a str,
    device: mutation_log::StreamId,
}

impl Legacy<'_> {
    fn existing(
        &self,
        origin: &str,
        unknown: &mut BTreeSet<String>,
        uploads: &mut Vec<(Source, Option<String>)>,
    ) -> Result<(), String> {
        if let Some(last) = snapshot_state::load_last(self.home, self.db)?
            .filter(|last| last.relay.as_deref() == Some(origin))
        {
            if let Some(at) = last
                .through
                .iter()
                .find(|at| at.owner_stream() == Some(self.device) && at.seq > 0)
            {
                let pos = Position {
                    signer: self.owner.to_owned(),
                    stream: self.device.to_hex(),
                    seq: at.seq,
                };
                if let Some((_, source)) =
                    attachment_cache::by_position(self.home, self.db, self.key, &pos)?
                {
                    if source
                        .file_name
                        .as_ref()
                        .is_some_and(|name| unknown.remove(name))
                    {
                        uploads.push((source, Some(at.entry_id.to_hex())));
                    }
                }
            }
        }
        if unknown.is_empty() {
            return Ok(());
        }
        let data = crate::host::owned::Tables::data_dir(self.home, self.db);
        for row in attachment_links::restored_at(&data, self.db, self.key)?.into_values() {
            let Some(name) = &row.source.file_name else {
                continue;
            };
            if !unknown.contains(name) {
                continue;
            }
            let Some(pos) = &row.source.position else {
                continue;
            };
            if pos.signer == self.owner
                && pos.stream == self.device.to_hex()
                && attachment_cache::by_position(self.home, self.db, self.key, pos)?
                    .is_some_and(|(_, held)| held == row.source)
            {
                unknown.remove(name);
                uploads.push((row.source, None));
            }
        }
        Ok(())
    }
}

fn covered(
    ctx: &Ctx<'_>,
    snapshot: &SnapshotBody,
    uploads: Vec<(Source, Option<String>)>,
) -> Option<Retirement> {
    let at = snapshot
        .through
        .iter()
        .find(|at| at.owner_stream() == Some(ctx.identity.stream))?;
    let mut local = Retirement::default();
    let mut found = false;
    for (source, entry) in uploads {
        let Some(position) = source.position.as_ref() else {
            continue;
        };
        if position.signer == ctx.owner_hex
            && position.stream == ctx.device_hex
            && position.seq > 0
            && (position.seq < at.seq
                || (position.seq == at.seq && entry.is_some_and(|id| id == at.entry_id.to_hex())))
        {
            local.include_upload(source);
            found = true;
        }
    }
    found.then_some(local)
}

// A long retained history is handled by the regular sweep. This one-off
// catch-up never walks the old stream or probes sequence numbers for files.
fn bounded_tail(ctx: &Ctx<'_>, streams: &[RelayStream], snapshot: &SnapshotBody) -> bool {
    let mut total = 0u64;
    for stream in streams {
        if stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex) {
            continue;
        }
        let covered = snapshot
            .through
            .iter()
            .find(|at| {
                let id = at.stream_id(ctx.owner_key());
                stream.is(&id.signer.to_hex(), &id.stream.to_hex())
            })
            .map_or(0, |at| at.seq);
        total = total.saturating_add(stream.head_seq.saturating_sub(covered));
    }
    total <= 4096
}

async fn verify(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    head: &mutation_log::StreamHead,
    snapshot: &SnapshotBody,
    local: &mut Retirement,
) -> Result<(), String> {
    let list = manifest_of(ctx, client, snapshot).await?;
    local.live = sweep_view::verify_attachments(ctx, client, &list).await?;
    let Some(tail) = read_tail(ctx, client, (streams, head, snapshot, true), None).await? else {
        return Err("snapshot changed during private attachment scan".into());
    };
    // This local-only pass never obtains or infers an inventory of cloud
    // objects. The signed manifest and verified retained log protect files.
    let seen = Seen {
        through: &snapshot.through,
        seq: head.seq,
        manifest_blob_id: snapshot.manifest_blob_id.to_hex(),
        manifest_bytes: snapshot.manifest_bytes,
        files: list
            .files
            .iter()
            .map(|file| (file.blob_id.as_str(), file.bytes))
            .collect(),
        list: &list,
        tail: &tail,
        listed: &BTreeMap::new(),
    };
    local.settle(ctx, client, &seen).await;
    Ok(())
}
