//! Chain-authenticated, streaming relay reader for schema-fence record recovery.

use std::collections::BTreeMap;

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, ReplayStreamHead};
use mutation_log::{entry_hash, verify_entry_signature, EntryHash, LAMPORT_LIMIT};

use super::super::{snapshot_entry, Ctx};
use super::recover::{consider_entry, Candidate, RecoveryScope};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};
use crate::log_sync::stream_reader::StreamReader;

pub(super) type SnapshotAnchors = BTreeMap<String, (u64, EntryHash, u64)>;

pub(super) struct SnapshotCache<'a> {
    pub(super) all_streams: &'a [RelayStream],
    pub(super) anchors: Option<SnapshotAnchors>,
}

impl<'a> SnapshotCache<'a> {
    pub(super) async fn ensure_loaded(
        &mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
    ) -> Result<(), String> {
        if self.anchors.is_none() {
            self.anchors = Some(load_snapshot_anchors(ctx, client, self.all_streams).await?);
        }
        Ok(())
    }

    pub(super) fn snap_seq(&self, stream: &RelayStream) -> u64 {
        self.anchors
            .as_ref()
            .and_then(|map| map.get(&stream.row()).map(|(seq, _, _)| *seq))
            .unwrap_or(0)
    }
}

struct StreamAnchor {
    first: u64,
    prev_hash: EntryHash,
    prev_lamport: Option<u64>,
    head_seq: u64,
    head_hash: EntryHash,
    head_order: u64,
    snap_seq: u64,
}

/// Stream already-applied entries for `stream` through `head`, verifying entry
/// signatures, `prev_hash` chain continuity, monotonic lamport, and anchoring to
/// `head.hash` / `head.order` (or the verified snapshot anchor when trimmed).
/// Returns `(candidates, used_snapshot)` where `used_snapshot` is true whenever any
/// scanned range was trimmed or covered by a snapshot anchor.
pub(super) async fn scan_stream_range(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    stream: &RelayStream,
    head: &ReplayStreamHead,
    snapshots: &mut SnapshotCache<'_>,
) -> Result<(BTreeMap<ReplayStamp, Candidate>, bool), String> {
    if stream.head_seq < head.seq {
        return Err(format!(
            "the relay holds fewer entries than accepted for stream {}",
            stream.device_id
        ));
    }
    let head_hash = EntryHash::from_hex(&head.hash)
        .map_err(|_| "a stream head row has a bad hash".to_owned())?;
    let snap_seq = snapshots.snap_seq(stream);
    let from_start = StreamAnchor {
        first: 1,
        prev_hash: EntryHash::ZERO,
        prev_lamport: None,
        head_seq: head.seq,
        head_hash,
        head_order: head.order,
        snap_seq,
    };
    match scan_authenticated_stream(ctx, client, scope, stream, from_start).await {
        Ok(found) => Ok((found, snap_seq > 0)),
        Err(error) if error.contains(BEHIND_THE_TRIM) => {
            let found =
                scan_after_snapshot(ctx, client, scope, stream, head, head_hash, snapshots).await?;
            Ok((found, true))
        }
        Err(error) => Err(error),
    }
}

async fn scan_after_snapshot(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    stream: &RelayStream,
    head: &ReplayStreamHead,
    head_hash: EntryHash,
    snapshots: &mut SnapshotCache<'_>,
) -> Result<BTreeMap<ReplayStamp, Candidate>, String> {
    snapshots.ensure_loaded(ctx, client).await?;
    let Some((snap_seq, snap_hash, snap_order)) = snapshots
        .anchors
        .as_ref()
        .and_then(|map| map.get(&stream.row()).copied())
        .filter(|(seq, _, _)| *seq > 0)
    else {
        return Err(format!(
            "stream {} was trimmed before its accepted head without a snapshot anchor",
            stream.device_id
        ));
    };
    if snap_seq > head.seq {
        return Ok(BTreeMap::new());
    }
    if snap_seq == head.seq {
        if snap_hash != head_hash || snap_order != head.order {
            return Err(format!(
                "snapshot anchor for stream {} disagrees with its accepted head",
                stream.device_id
            ));
        }
        return Ok(BTreeMap::new());
    }
    let after_snap = StreamAnchor {
        first: snap_seq + 1,
        prev_hash: snap_hash,
        prev_lamport: Some(snap_order),
        head_seq: head.seq,
        head_hash,
        head_order: head.order,
        snap_seq,
    };
    scan_authenticated_stream(ctx, client, scope, stream, after_snap).await
}

async fn scan_authenticated_stream(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    stream: &RelayStream,
    anchor: StreamAnchor,
) -> Result<BTreeMap<ReplayStamp, Candidate>, String> {
    let mut reader = StreamReader::new(
        &stream.writer,
        &stream.device_id,
        anchor.first,
        Some(anchor.head_seq),
    );
    let mut expected_seq = anchor.first;
    let mut expected_prev = anchor.prev_hash;
    let mut last_lamport = anchor.prev_lamport;
    let mut last_hash = None;
    let mut found = BTreeMap::new();
    loop {
        reader.fill(&ctx.database_id, client).await?;
        let Some(entry) = reader.pop() else {
            break;
        };
        let header = entry.header();
        if header.database_id != ctx.database
            || header.node_key.to_hex() != stream.writer
            || header.device_id.to_hex() != stream.device_id
            || header.writer_seq != expected_seq
        {
            return Err("the relay returned an unexpected entry during recovery".into());
        }
        if (expected_seq == 1) != (header.prev_hash == EntryHash::ZERO)
            || header.prev_hash != expected_prev
        {
            return Err(format!(
                "entry {expected_seq} of stream {} does not chain to its predecessor during recovery",
                stream.device_id
            ));
        }
        if header.lamport == 0
            || header.lamport >= LAMPORT_LIMIT
            || last_lamport.is_some_and(|prev| header.lamport <= prev)
        {
            return Err(format!(
                "entry {expected_seq} of stream {} carries an invalid lamport during recovery",
                stream.device_id
            ));
        }
        verify_entry_signature(&entry).map_err(|error| {
            format!(
                "entry {expected_seq} of stream {} failed signature verification during recovery: {error}",
                stream.device_id
            )
        })?;
        let hash = entry_hash(&entry).map_err(|error| {
            format!(
                "entry {expected_seq} of stream {} failed hash verification during recovery: {error}",
                stream.device_id
            )
        })?;
        let snapshot_covered = expected_seq <= anchor.snap_seq;
        expected_prev = hash;
        last_hash = Some(hash);
        last_lamport = Some(header.lamport);
        expected_seq += 1;
        consider_entry(ctx, scope, entry, None, snapshot_covered, &mut found);
    }
    if expected_seq != anchor.head_seq + 1
        || last_hash != Some(anchor.head_hash)
        || last_lamport != Some(anchor.head_order)
    {
        return Err(format!(
            "recovered history for stream {} did not match its accepted head",
            stream.device_id
        ));
    }
    Ok(found)
}

async fn load_snapshot_anchors(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<SnapshotAnchors, String> {
    let Some((_, body)) = snapshot_entry::snapshot_head(ctx, client, streams).await? else {
        return Ok(BTreeMap::new());
    };
    let publisher = ctx.birth_entry.header().node_key;
    Ok(body
        .through
        .iter()
        .map(|at| {
            let id = at.stream_id(publisher);
            (
                format!("{}:{}", id.node_key.to_hex(), id.device_id.to_hex()),
                (at.writer_seq, at.entry_hash, at.order),
            )
        })
        .collect())
}
