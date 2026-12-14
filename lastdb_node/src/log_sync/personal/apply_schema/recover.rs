//! Recover overwritten compatible record predecessors and lowered-window records
//! across applied relay streams, the local spool, and the relay's verified snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{KeyValue, Mutation, Schema};
use mutation_log::{EntryHash, EntryHeader, SealOpener, SignedEntry, StreamKind};

use super::super::apply::{failed, stamp_of};
use super::super::body::{self, Change, RecordChange, RecordFile};
use super::super::{cited, member_streams, Ctx};
use super::recover_blob::MaterializedStream;
use super::recover_select::{combine_with_snapshot, materialize_digest};
use super::recover_snapshot::{collect_from_snapshot, has_snapshot_stream, SnapshotQuery};
use super::recover_stream::{scan_stream_range, SnapshotCache};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

const SPOOL_PAGE: u32 = relay_protocol::MAX_BATCH_U32;

pub(super) type RecoveredRecords = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;

pub(super) struct LoweredWindowData {
    pub(super) records: RecoveredRecords,
    pub(super) snapshot_tombstones: BTreeMap<String, ReplayStamp>,
    pub(super) synthetic_tombstones: Vec<String>,
    pub(super) live_synthetic_subslots: Vec<String>,
}

pub(super) struct ReconcileOutcome {
    pub(super) deferred: Vec<String>,
    pub(super) recovered: RecoveredRecords,
}

pub(super) struct RecoveryScope<'a> {
    applying: (&'a str, u64),
    target: &'a Schema,
    floor: &'a ReplayStamp,
    ceiling: Option<&'a ReplayStamp>,
    digests: Option<&'a BTreeSet<String>>,
}

pub(super) struct Candidate {
    pub(super) digest: String,
    pub(super) header: EntryHeader,
    pub(super) file_sha256: Option<String>,
    pub(super) record: RecordChange,
    /// The member proposal this owner write accepts. Its signer is the writer of the record.
    pub(super) accepted: Option<EntryHash>,
    pub(super) spooled_file: Option<PathBuf>,
    pub(super) snapshot_covered: bool,
}

/// Reconcile stored records of `schema_name` against `floor` and optional pruned
/// `target`, recovering any compatible post-floor predecessors from already-applied
/// relay streams, the relay's verified snapshot, and the local spool.
pub(super) async fn reconcile_with_recovery(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    applying: (&str, u64),
    schema_name: &str,
    floor: &ReplayStamp,
    target: Option<&Schema>,
) -> Result<ReconcileOutcome, String> {
    let manager = ctx.store.mutation_manager();
    let fail = |error| failed("a schema of another device could not be reconciled", &error);
    let mut deferred_recovered = BTreeMap::new();
    if let Some(target_schema) = target {
        let targets = manager
            .find_incompatible_replay_digests(schema_name, floor, target_schema)
            .await
            .map_err(fail)?;
        if !targets.is_empty() {
            let digest_set: BTreeSet<String> = targets.keys().cloned().collect();
            let known_keys: BTreeMap<String, KeyValue> = targets
                .into_iter()
                .filter_map(|(digest, key)| key.map(|k| (digest, k)))
                .collect();
            let scope = RecoveryScope {
                applying,
                target: target_schema,
                floor,
                ceiling: None,
                digests: Some(&digest_set),
            };
            let (materialized, _) = collect_materialized(ctx, client, &scope, &known_keys).await?;
            for (digest, entries) in materialized {
                if entries.is_empty() {
                    continue;
                }
                if let Some(deferred) = manager
                    .recover_live_incompatible_digest(schema_name, floor, target_schema, entries)
                    .await
                    .map_err(fail)?
                {
                    deferred_recovered.insert(digest, deferred);
                }
            }
        }
    }
    let deferred = manager
        .reconcile_replay_schema_floor(schema_name, floor, target, &deferred_recovered)
        .await
        .map_err(fail)?;
    Ok(ReconcileOutcome {
        deferred,
        recovered: deferred_recovered,
    })
}

/// Collect and materialize compatible records and snapshot tombstones of `target` in
/// `(new_drop, old_drop]` when an out-of-order schema operation lowers `drop-winner`.
pub(super) async fn collect_window_recovery(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    applying: (&str, u64),
    target: &Schema,
    new_drop: &ReplayStamp,
    old_drop: &ReplayStamp,
) -> Result<LoweredWindowData, String> {
    let (live_keys, live_synthetic_subslots, synthetic_tombstones) = ctx
        .store
        .mutation_manager()
        .scan_lowered_window_state(&target.name, old_drop)
        .await
        .map_err(|error| failed("a schema lowered window could not be scanned", &error))?;
    let scope = RecoveryScope {
        applying,
        target,
        floor: new_drop,
        ceiling: Some(old_drop),
        digests: None,
    };
    let (records, snapshot_tombstones) =
        collect_materialized(ctx, client, &scope, &live_keys).await?;
    Ok(LoweredWindowData {
        records,
        snapshot_tombstones,
        synthetic_tombstones,
        live_synthetic_subslots,
    })
}

async fn collect_materialized(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    known_keys: &BTreeMap<String, KeyValue>,
) -> Result<(RecoveredRecords, BTreeMap<String, ReplayStamp>), String> {
    let listed = member_streams::list(ctx, client).await?;
    let has_snapshot = has_snapshot_stream(ctx, &listed.streams);
    let mut candidates = BTreeMap::new();
    let used_snapshot = collect_from_relay(
        ctx,
        client,
        scope,
        &listed.streams,
        has_snapshot,
        &mut candidates,
    )
    .await?;
    collect_from_spool(ctx, scope, &mut candidates).await?;
    name_proposers(ctx, &mut candidates).await?;
    let (mut snap_entries, snap_tombstones) = if has_snapshot || used_snapshot {
        let mut all_known_keys = known_keys.clone();
        for cand in candidates.values() {
            all_known_keys
                .entry(cand.digest.clone())
                .or_insert_with(|| cand.record.mutation.key_value.clone());
        }
        let snap_query = SnapshotQuery {
            bounds: (scope.floor, scope.ceiling),
            target: scope.target,
            filter_digests: scope.digests,
            known_keys: &all_known_keys,
        };
        collect_from_snapshot(ctx, client, &listed.streams, &snap_query).await?
    } else {
        (BTreeMap::new(), BTreeMap::new())
    };
    let mut grouped: BTreeMap<String, Vec<(ReplayStamp, Candidate)>> = BTreeMap::new();
    for (stamp, cand) in candidates {
        grouped
            .entry(cand.digest.clone())
            .or_default()
            .push((stamp, cand));
    }
    let mut all_digests: BTreeSet<String> = snap_entries.keys().cloned().collect();
    all_digests.extend(grouped.keys().cloned());
    let has_ceiling = scope.ceiling.is_some();
    let mut out = BTreeMap::new();
    for digest in all_digests {
        let from_snap = snap_entries.remove(&digest).unwrap_or_default();
        let stream_entries = if let Some(list) = grouped.remove(&digest) {
            materialize_digest(ctx, client, list, &from_snap).await?
        } else {
            MaterializedStream::empty()
        };
        let combined = combine_with_snapshot(from_snap, stream_entries, has_ceiling);
        if !combined.is_empty() {
            out.insert(digest, combined);
        }
    }
    Ok((out, snap_tombstones))
}

/// An owner write that accepts a proposal names the proposer as the writer of the record.
/// The write names the proposal by its entry id; the row of the cited proposal names its
/// signer.
async fn name_proposers(
    ctx: &Ctx<'_>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let accepted: Vec<EntryHash> = candidates
        .values()
        .filter_map(|candidate| candidate.accepted)
        .collect();
    if accepted.is_empty() {
        return Ok(());
    }
    let proposals = cited::load(ctx, &accepted).await?;
    for candidate in candidates.values_mut() {
        let proposer = candidate
            .accepted
            .and_then(|proposal| proposals.get(&proposal))
            .filter(|meta| meta.proposal);
        if let Some(meta) = proposer {
            candidate.record.mutation.writer = Some(meta.position.node_key.to_hex());
        }
    }
    Ok(())
}

async fn collect_from_relay(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    listed_streams: &[RelayStream],
    has_snapshot: bool,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<bool, String> {
    let streams: Vec<&RelayStream> = listed_streams
        .iter()
        .filter(|s| {
            !(s.is(&ctx.publisher_hex, &ctx.birth_device_hex)
                || s.is(&ctx.publisher_hex, &ctx.snapshot_device_hex))
        })
        .collect();
    let names: Vec<String> = streams.iter().map(|s| s.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let mut snapshots = SnapshotCache {
        all_streams: listed_streams,
        anchors: None,
    };
    if has_snapshot {
        snapshots.ensure_loaded(ctx, client).await?;
    }
    let mut used_snapshot = false;
    for (stream, head) in streams.iter().zip(heads) {
        let Some(head) = head.filter(|held| held.seq > 0) else {
            continue;
        };
        let (stream_candidates, stream_used_snap) =
            scan_stream_range(ctx, client, scope, stream, &head, &mut snapshots).await?;
        used_snapshot |= stream_used_snap;
        for (stamp, cand) in stream_candidates {
            merge_candidate(candidates, stamp, cand);
        }
    }
    Ok(used_snapshot)
}

async fn collect_from_spool(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let status = ctx.runtime.accepted_status();
    let mut after = status.acked;
    if status.head <= after {
        return Ok(());
    }
    let own_cap = (scope.applying.0 == ctx.own_stream).then(|| scope.applying.1.saturating_sub(1));
    loop {
        if own_cap.is_some_and(|cap| after >= cap) {
            break;
        }
        let runtime = Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, SPOOL_PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            break;
        }
        for item in page.items {
            if own_cap.is_some_and(|cap| item.sequence > cap) {
                return Ok(());
            }
            after = item.sequence;
            let entry = mutation_log::SignedEntry::from_frame(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            consider_entry(
                ctx,
                scope,
                entry,
                item.file.map(|f| f.path),
                false,
                candidates,
            );
        }
    }
    Ok(())
}

pub(super) fn consider_entry(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    entry: SignedEntry,
    spooled_file: Option<PathBuf>,
    snapshot_covered: bool,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) {
    let SignedEntry::Data { header, body } = entry else {
        return;
    };
    let stamp = stamp_of(&header);
    if body.stream != StreamKind::Direct
        || &stamp <= scope.floor
        || scope.ceiling.is_some_and(|cap| &stamp > cap)
    {
        return;
    }
    let Some(plain) = ctx.sealer.open(&header, &body.payload) else {
        return;
    };
    let Ok(Change::Record(mut record)) = body::parse(&plain).and_then(|a| body::classify(&a))
    else {
        return;
    };
    if record.mutation.schema_name != scope.target.name {
        return;
    }
    let by_owner = header.node_key == ctx.owner_key();
    if !by_owner {
        record.mutation.writer = Some(header.node_key.to_hex());
    }
    let accepted = body.incorporated_from.filter(|_| by_owner);
    let file_marker = match &record.file {
        RecordFile::Put(marker) => {
            if body.file.is_none() || marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
                return;
            }
            Some(marker)
        }
        RecordFile::Keep | RecordFile::Clear => None,
    };
    let inline_ref = record
        .inline
        .as_ref()
        .or(record.mutation.inline_write.as_ref());
    let Some(digest) = ctx
        .store
        .mutation_manager()
        .replay_recovery_record_digest(scope.target, &record.mutation, file_marker, inline_ref)
        .filter(|digest| scope.digests.is_none_or(|set| set.contains(digest)))
    else {
        return;
    };
    let file_sha256 = body.file.map(|file| file.to_hex());
    merge_candidate(
        candidates,
        stamp,
        Candidate {
            digest,
            header,
            file_sha256,
            record: *record,
            accepted,
            spooled_file,
            snapshot_covered,
        },
    );
}

fn merge_candidate(
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
    stamp: ReplayStamp,
    cand: Candidate,
) {
    if let Some(existing) = candidates.get_mut(&stamp) {
        if existing.spooled_file.is_none() && cand.spooled_file.is_some() {
            existing.spooled_file = cand.spooled_file;
        }
        existing.snapshot_covered |= cand.snapshot_covered;
        return;
    }
    candidates.insert(stamp, cand);
}
