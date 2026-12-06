//! Recover overwritten compatible record predecessors when a late schema fence
//! prunes inherited fields from an installed schema.
//!
//! Only runs when a read-only scan finds at least one post-floor live record or
//! deferred `SavedReplayFields` row incompatible with the pruned target schema.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{Mutation, Schema};
use mutation_log::{EntryHeader, SealOpener, SignedEntry, StreamKind};

use super::super::apply::{failed, stamp_of};
use super::super::body::{self, Change, RecordChange, RecordFile};
use super::super::{member_streams, Ctx};
use super::recover_select::materialize_digest;
use super::recover_stream::{scan_stream_range, SnapshotCache};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

const SPOOL_PAGE: u32 = relay_protocol::MAX_BATCH_U32;

pub(super) type RecoveredRecords = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;

pub(super) struct ReconcileOutcome {
    pub(super) deferred: Vec<String>,
    pub(super) recovered: RecoveredRecords,
}

pub(super) struct RecoveryScope<'a> {
    applying: (&'a str, u64),
    target: &'a Schema,
    floor: &'a ReplayStamp,
    digests: &'a BTreeSet<String>,
}

pub(super) struct Candidate {
    pub(super) digest: String,
    pub(super) header: EntryHeader,
    pub(super) file_sha256: Option<String>,
    pub(super) record: RecordChange,
    pub(super) spooled_file: Option<PathBuf>,
}

/// Reconcile stored records of `schema_name` against `floor` and optional pruned
/// `target`, recovering any compatible post-floor predecessors from already-applied
/// relay streams and the local spool before pruning incompatible overwrites.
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
        let digests = manager
            .find_incompatible_replay_digests(schema_name, floor, target_schema)
            .await
            .map_err(fail)?;
        if !digests.is_empty() {
            let scope = RecoveryScope {
                applying,
                target: target_schema,
                floor,
                digests: &digests,
            };
            let mut candidates = BTreeMap::new();
            collect_from_relay(ctx, client, &scope, &mut candidates).await?;
            collect_from_spool(ctx, &scope, &mut candidates).await?;
            let mut grouped: BTreeMap<String, Vec<(ReplayStamp, Candidate)>> = BTreeMap::new();
            for (stamp, cand) in candidates {
                grouped
                    .entry(cand.digest.clone())
                    .or_default()
                    .push((stamp, cand));
            }
            for (digest, list) in grouped {
                let entries = materialize_digest(ctx, client, list).await?;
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

async fn collect_from_relay(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let listed = member_streams::list(ctx, client).await?;
    let streams: Vec<&RelayStream> = listed
        .streams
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
        all_streams: &listed.streams,
        anchors: None,
    };
    for (stream, head) in streams.iter().zip(heads) {
        let Some(head) = head.filter(|held| held.seq > 0) else {
            continue;
        };
        let stream_candidates =
            scan_stream_range(ctx, client, scope, stream, &head, &mut snapshots).await?;
        for (stamp, cand) in stream_candidates {
            merge_candidate(candidates, stamp, cand);
        }
    }
    Ok(())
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
            let entry: SignedEntry = serde_json::from_slice(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            consider_entry(ctx, scope, entry, item.file.map(|f| f.path), candidates);
        }
    }
    Ok(())
}

pub(super) fn consider_entry(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    entry: SignedEntry,
    spooled_file: Option<PathBuf>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) {
    let SignedEntry::Data { header, body } = entry else {
        return;
    };
    let stamp = stamp_of(&header);
    if body.stream != StreamKind::Direct || &stamp <= scope.floor {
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
    if header.node_key != ctx.owner_key() {
        record.mutation.writer = Some(header.node_key.to_hex());
    } else if let Some(from) = &body.incorporated_from {
        record.mutation.writer = Some(from.node_key.to_hex());
    }
    if let RecordFile::Put(marker) = &record.file {
        if body.file.is_none() || marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
            return;
        }
    }
    let Some(digest) = ctx
        .store
        .mutation_manager()
        .replay_record_digest(scope.target, &record.mutation)
        .filter(|digest| scope.digests.contains(digest))
    else {
        return;
    };
    let file_sha256 = body.file.map(|file| file.sha256.to_hex());
    merge_candidate(
        candidates,
        stamp,
        Candidate {
            digest,
            header,
            file_sha256,
            record: *record,
            spooled_file,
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
        return;
    }
    candidates.insert(stamp, cand);
}
