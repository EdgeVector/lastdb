//! Identify only objects replaced by the current signed snapshot before trimming their entries.

use std::collections::{BTreeMap, BTreeSet};

use mutation_log::{named_blobs, EntryId, SignedEntry, SnapshotBody, SnapshotThrough, StreamHead};

use super::super::attachment_retirement::Covered;
use super::super::snapshot_manifest::{validate_native, Manifest, MANIFEST_LIMIT};
use super::super::sweep_verify::{verify_entry, EntryCheck, Position};
use super::super::sweep_view::Seen;
use super::super::Ctx;
use super::SweepTurn;
use crate::log_sync::relay::{LogReadError, RelayClient, StreamHead as RelayStream};

/// The previous snapshot is unavailable after its stream has been trimmed.
enum Previous {
    First,
    Found(StreamHead, SnapshotBody),
    Trimmed,
}

struct Capture<'a, 'b> {
    ctx: &'a Ctx<'b>,
    client: &'a RelayClient,
    head: StreamHead,
    older: bool,
}

/// True when `snapshot.through` covers any non-owner stream.
pub(super) fn covers_member(ctx: &Ctx<'_>, snapshot: &SnapshotBody) -> bool {
    let owner = ctx.owner_key();
    snapshot
        .through
        .iter()
        .any(|at| at.seq > 0 && at.stream_id(owner).signer != owner)
}

/// Listed candidate digests no longer needed by the current snapshot or its tail.
pub(super) fn dead(
    candidates: &Option<(EntryId, BTreeSet<String>)>,
    listed: &BTreeMap<String, u64>,
    seen: &Seen<'_>,
) -> Result<Vec<String>, String> {
    Ok(candidates
        .as_ref()
        .ok_or("missing sweep candidates")?
        .1
        .iter()
        .filter(|digest| listed.contains_key(digest.as_str()) && !seen.needs(digest.as_str()))
        .cloned()
        .collect())
}

/// Capture replacement evidence once before the first trim in this sweep.
pub(super) async fn cache(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    turn: &mut SweepTurn<'_>,
    target: (&[RelayStream], &StreamHead, &SnapshotBody, bool),
    listed: &BTreeMap<String, u64>,
) -> Result<(), String> {
    let (streams, head, snapshot, fence_members) = target;
    if turn
        .candidates
        .as_ref()
        .is_some_and(|(id, _)| *id == head.entry_id)
    {
        turn.local.resume(ctx, client, head.entry_id);
        return super::state::remember_candidates(ctx, client, &turn.candidates);
    }
    let found = capture(ctx, client, head, snapshot, streams, fence_members, listed).await?;
    let ids = turn.local.capture(ctx, client, head.entry_id, found);
    turn.candidates = Some((head.entry_id, ids));
    super::state::remember_candidates(ctx, client, &turn.candidates)
}

/// Read the previous signed snapshot and the current entry that supersedes it.
async fn previous(capture: &Capture<'_, '_>) -> Result<Previous, String> {
    let Capture {
        ctx, client, head, ..
    } = *capture;
    if head.seq == 1 {
        return Ok(Previous::First);
    }
    let page = match client
        .read_page(
            &ctx.database_id,
            &ctx.owner_hex,
            Some(&ctx.snapshot_device_hex),
            head.seq - 1,
            None,
            2,
        )
        .await
    {
        Ok(page) => page,
        Err(LogReadError::Trimmed(_)) => return Ok(Previous::Trimmed),
        Err(error) => return Err(error.into()),
    };
    if page.unsupported || page.omitted_unknown || !page.segments.is_empty() {
        return Err("the snapshot stream contains an unreadable entry".into());
    }
    let mut entries = page.entries.into_iter();
    let old = entries
        .next()
        .ok_or("the previous snapshot is missing")?
        .entry;
    let current = entries
        .next()
        .ok_or("the current snapshot is missing")?
        .entry;
    let old_header = old.header();
    if old_header.seq != head.seq - 1
        || old_header.signer != ctx.owner_key()
        || old_header.stream != ctx.snapshot_device
        || old_header.database_id != ctx.database
        || old_header.seen != [ctx.creation_entry_id]
        || (old_header.seq == 1) != (old_header.prev == EntryId::ZERO)
        || old_header.time_ms == 0
        || old_header.time_ms >= head.time
        || old.needs_newer().is_some()
        || current.id() != head.entry_id
        || current.header().prev != old.id()
    {
        return Err("the previous snapshot does not chain to the current snapshot".into());
    }
    let old_head = StreamHead {
        entry_id: old.id(),
        seq: old_header.seq,
        time: old_header.time_ms,
    };
    let SignedEntry::Snapshot { body, .. } = old else {
        return Err("the previous entry is not a snapshot".into());
    };
    if body.manifest_bytes == 0 || body.manifest_bytes > MANIFEST_LIMIT {
        return Err("the previous snapshot names a manifest of an unusable length".into());
    }
    if !matches!(current, SignedEntry::Snapshot { .. }) {
        return Err("the current entry is not a snapshot".into());
    }
    Ok(Previous::Found(old_head, body))
}

/// A trim removes every predecessor. Walk the entire available chain first.
/// Each successful read proves that the sequence decreased by exactly one.
pub(super) async fn capture(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    head: &StreamHead,
    snapshot: &SnapshotBody,
    streams: &[RelayStream],
    fence_members: bool,
    listed: &BTreeMap<String, u64>,
) -> Result<Covered, String> {
    let mut capture = Capture {
        ctx,
        client,
        head: *head,
        older: false,
    };
    let mut current = snapshot.clone();
    let mut candidates = Covered::default();
    let mut interrupted = BTreeSet::new();
    loop {
        let prior = match previous(&capture).await? {
            Previous::First => None,
            Previous::Found(older, body) => Some((older, body)),
            Previous::Trimmed => break,
        };
        let before = prior.as_ref().map(|(_, body)| body);
        covered(
            &capture,
            &current,
            before,
            streams,
            fence_members,
            &mut candidates,
        )
        .await?;
        let Some((older, body)) = prior else { break };
        // Only a superseded signed snapshot can release its interrupted uploads.
        add_previous_files(
            ctx,
            client,
            &body,
            listed,
            &mut candidates,
            &mut interrupted,
        )
        .await?;
        candidates.resume_local(ctx, client, older.entry_id);
        let mut outstanding = None;
        super::state::resume_candidates(ctx, client, older.entry_id, &mut outstanding);
        if let Some((_, saved)) = outstanding {
            candidates.digests.extend(saved);
            break;
        }
        capture.head = older;
        capture.older = true;
        current = body;
    }
    // Give the verified logs and manifests priority over optional cleanup.
    let room = super::state::MAX_CACHED_DIGESTS.saturating_sub(candidates.digests.len());
    candidates
        .digests
        .extend(interrupted.into_iter().take(room));
    Ok(candidates)
}

/// An earlier trim can leave some streams unavailable. Prove each interval
/// separately so that a missing one cannot erase the evidence of another
/// stream or a signed manifest. Never keep an interval's partial results.
async fn covered(
    capture: &Capture<'_, '_>,
    snapshot: &SnapshotBody,
    previous: Option<&SnapshotBody>,
    streams: &[RelayStream],
    fence_members: bool,
    candidates: &mut Covered,
) -> Result<(), String> {
    let ctx = capture.ctx;
    let owner = ctx.owner_key();
    if let Some(old) = previous {
        for position in &old.through {
            if !snapshot.through.iter().any(|at| at.covers(position, owner)) {
                return Err("the current snapshot does not cover the previous snapshot".into());
            }
        }
    }
    for at in snapshot.through.iter().filter(|at| at.seq > 0) {
        let id = at.stream_id(owner);
        if !fence_members && id.signer != owner {
            return Err("the snapshot covers a member stream that this sweep did not fence".into());
        }
        if id.signer == owner && id.stream == ctx.snapshot_device {
            return Err("a snapshot cannot cover its own stream".into());
        }
        let stream = streams
            .iter()
            .find(|stream| stream.is(&id.signer.to_hex(), &id.stream.to_hex()))
            .ok_or("the relay lacks a snapshot-covered stream")?;
        let before =
            previous.and_then(|old| old.through.iter().find(|pos| pos.stream_id(owner) == id));
        let mut interval = Covered::default();
        if scan(capture, stream, before, at, &mut interval).await? {
            candidates.merge(interval);
        }
    }
    Ok(())
}

/// Add the previous manifest and its files only when the relay still lists them.
async fn add_previous_files(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    old: &SnapshotBody,
    listed: &BTreeMap<String, u64>,
    candidates: &mut Covered,
    interrupted: &mut BTreeSet<String>,
) -> Result<(), String> {
    let manifest = old.manifest_blob_id.to_hex();
    if listed.get(&manifest) != Some(&old.manifest_bytes) {
        return Ok(());
    }
    // Another sweep can finish deleting this superseded manifest after
    // listing. A confirmed absence yields no file evidence for this cut.
    let Some(raw) = client
        .snapshot_object(&ctx.database_id, &manifest, old.manifest_bytes)
        .await?
    else {
        return Ok(());
    };
    let files = Manifest::read_stored(&raw).map_err(|_| "the previous manifest is invalid")?;
    validate_native(&files)?;
    candidates.manifest(ctx, client, &files).await;
    if interrupted.len() < super::state::MAX_CACHED_DIGESTS {
        super::super::snapshot_receipt::collect(
            ctx,
            client,
            &files,
            &old.through,
            listed,
            interrupted,
        )
        .await?;
    }
    candidates.digests.insert(manifest);
    for file in files.files {
        if listed.get(&file.blob_id) == Some(&file.bytes) {
            candidates.digests.insert(file.blob_id);
        }
    }
    Ok(())
}

/// Scan only the interval since the previous signed snapshot. The boundary can
/// fall inside a page or a segment. Retire only whole storage items.
async fn scan(
    capture: &Capture<'_, '_>,
    stream: &RelayStream,
    before: Option<&SnapshotThrough>,
    through: &SnapshotThrough,
    candidates: &mut Covered,
) -> Result<bool, String> {
    let mut pos = Position {
        seq: before.map_or(0, |at| at.seq),
        hash: Some(before.map_or(EntryId::ZERO, |at| at.entry_id)),
        time: Some(before.map_or(0, |at| at.time)),
    };
    while pos.seq < through.seq {
        super::super::engine::send_waiting(capture.ctx, capture.client).await;
        let page = match capture
            .client
            .read_page(
                &capture.ctx.database_id,
                &stream.writer,
                Some(&stream.stream),
                pos.seq + 1,
                None,
                16,
            )
            .await
        {
            Ok(page) => page,
            Err(LogReadError::Trimmed(_)) => return Ok(false),
            Err(LogReadError::Missing { .. }) if capture.older => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        if page.unsupported || page.omitted_unknown || page.entries.is_empty() {
            return Err(format!(
                "stream {} has an unreadable covered interval",
                stream.row()
            ));
        }
        if page
            .segments
            .first()
            .is_some_and(|(end, _)| *end <= through.seq)
        {
            candidates.digests.extend(page.omitted_named);
        }
        candidates.digests.extend(
            page.segments
                .into_iter()
                .filter_map(|(end, digest)| (end <= through.seq).then_some(digest)),
        );
        for item in page.entries {
            if pos.seq >= through.seq {
                break;
            }
            if item.entry.needs_newer().is_some() || item.entry.not_understood_label().is_some() {
                return Err(format!(
                    "stream {} contains an unreadable entry",
                    stream.row()
                ));
            }
            match verify_entry(capture.ctx, &capture.head, stream, pos, &item.entry, None)? {
                EntryCheck::Valid { hash, time } => {
                    pos = Position {
                        seq: pos.seq + 1,
                        hash: Some(hash),
                        time: Some(time),
                    };
                    if item.stored_through <= through.seq {
                        if capture.client.uses_named_files() {
                            candidates.entry(capture.ctx, &item.entry);
                        }
                        candidates.digests.extend(
                            named_blobs(&item.entry)
                                .iter()
                                .map(mutation_log::Hex32::to_hex),
                        );
                        if let Some(extra) = super::super::sweep_view::transfer_chunk_digests(
                            capture.ctx,
                            &item.entry,
                        ) {
                            candidates.digests.extend(extra);
                        }
                    }
                }
                EntryCheck::InvalidMember(reason) => {
                    return Err(format!(
                        "stream {} has an invalid entry: {reason}",
                        stream.row()
                    ));
                }
            }
        }
    }
    if pos.hash != Some(through.entry_id) || pos.time != Some(through.time) {
        return Err(format!(
            "stream {} does not match the signed snapshot",
            stream.row()
        ));
    }
    Ok(true)
}
