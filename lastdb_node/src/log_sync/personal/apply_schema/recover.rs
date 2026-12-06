//! Recover overwritten compatible record predecessors when a late schema fence
//! prunes inherited fields from an installed schema.
//!
//! Only runs when a read-only scan finds at least one post-floor live record or
//! deferred `SavedReplayFields` row incompatible with the pruned target schema.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{Mutation, MutationType, Schema};
use mutation_log::{
    verify_entry_signature, DataBody, EntryHeader, SealOpener, SignedEntry, StreamKind,
};

use super::super::apply::{failed, prepare, stamp_of};
use super::super::body::{self, Change, RecordChange, RecordFile};
use super::super::{files, member_streams, snapshot_entry, Ctx};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};
use crate::log_sync::stream_reader::StreamReader;
use crate::profile::private_fs as disk;

const SPOOL_PAGE: u32 = relay_protocol::MAX_BATCH_U32;

pub(super) type RecoveredRecords = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;

pub(super) struct ReconcileOutcome {
    pub(super) deferred: Vec<String>,
    pub(super) recovered: RecoveredRecords,
}

struct RecoveryScope<'a> {
    applying: (&'a str, u64),
    target: &'a Schema,
    floor: &'a ReplayStamp,
    digests: &'a BTreeSet<String>,
}

struct Candidate {
    digest: String,
    header: EntryHeader,
    body: DataBody,
    record: RecordChange,
    spooled_file: Option<PathBuf>,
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
    let mut recovered = BTreeMap::new();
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
            recovered = materialize_candidates(ctx, client, candidates).await?;
        }
    }
    let deferred = manager
        .reconcile_replay_schema_floor(schema_name, floor, target, &recovered)
        .await
        .map_err(fail)?;
    Ok(ReconcileOutcome {
        deferred,
        recovered,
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
    let mut snapshot_positions: Option<BTreeMap<String, u64>> = None;
    let own_cap = (scope.applying.0 == ctx.own_stream).then(|| scope.applying.1.saturating_sub(1));
    for (stream, head) in streams.iter().zip(heads) {
        let limit = if stream.is(&ctx.node_hex, &ctx.device_hex) {
            let cap = head
                .as_ref()
                .filter(|held| held.frozen)
                .map_or(stream.head_seq, |held| held.seq.min(stream.head_seq));
            own_cap.map_or(cap, |c| c.min(cap))
        } else {
            head.as_ref().map_or(0, |h| h.seq).min(stream.head_seq)
        };
        if limit == 0 {
            continue;
        }
        let entries = read_stream_range(
            ctx,
            client,
            stream,
            limit,
            &listed.streams,
            &mut snapshot_positions,
        )
        .await?;
        for entry in entries {
            consider_entry(ctx, scope, entry, None, candidates);
        }
    }
    Ok(())
}

async fn read_stream_range(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    stream: &RelayStream,
    limit: u64,
    all_streams: &[RelayStream],
    snapshot_positions: &mut Option<BTreeMap<String, u64>>,
) -> Result<Vec<SignedEntry>, String> {
    match drain_verified(ctx, client, stream, 1, limit).await {
        Ok(entries) => Ok(entries),
        Err(error) if error.contains(BEHIND_THE_TRIM) => {
            if snapshot_positions.is_none() {
                *snapshot_positions =
                    Some(load_snapshot_positions(ctx, client, all_streams).await?);
            }
            let pos = snapshot_positions
                .as_ref()
                .and_then(|map| map.get(&stream.row()).copied())
                .unwrap_or(0);
            if pos >= limit {
                return Ok(Vec::new());
            }
            drain_verified(ctx, client, stream, pos + 1, limit).await
        }
        Err(error) => Err(error),
    }
}

async fn drain_verified(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    stream: &RelayStream,
    first: u64,
    limit: u64,
) -> Result<Vec<SignedEntry>, String> {
    let mut reader = StreamReader::new(&stream.writer, &stream.device_id, first, Some(limit));
    let mut out = Vec::new();
    loop {
        reader.fill(&ctx.database_id, client).await?;
        let Some(entry) = reader.pop() else {
            break;
        };
        if verify_entry_signature(&entry).is_err() {
            if stream.writer != ctx.publisher_hex {
                break;
            }
            return Err(
                "an owner stream entry failed signature verification during recovery".into(),
            );
        }
        out.push(entry);
    }
    Ok(out)
}

async fn load_snapshot_positions(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<BTreeMap<String, u64>, String> {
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
                at.writer_seq,
            )
        })
        .collect())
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

fn consider_entry(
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
    if let Some(existing) = candidates.get_mut(&stamp) {
        if existing.spooled_file.is_none() && spooled_file.is_some() {
            existing.spooled_file = spooled_file;
        }
        return;
    }
    candidates.insert(
        stamp,
        Candidate {
            digest,
            header,
            body,
            record: *record,
            spooled_file,
        },
    );
}

async fn materialize_candidates(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    candidates: BTreeMap<ReplayStamp, Candidate>,
) -> Result<RecoveredRecords, String> {
    let mut grouped: BTreeMap<String, Vec<(ReplayStamp, Candidate)>> = BTreeMap::new();
    for (stamp, cand) in candidates {
        grouped
            .entry(cand.digest.clone())
            .or_default()
            .push((stamp, cand));
    }
    let mut out: RecoveredRecords = BTreeMap::new();
    for (digest, list) in grouped {
        let max_delete = list
            .iter()
            .filter(|(_, c)| {
                matches!(
                    c.record.mutation.mutation_type,
                    MutationType::Delete | MutationType::Purge
                )
            })
            .map(|(stamp, _)| stamp.clone())
            .max();
        let mut prepared = Vec::new();
        for (stamp, mut cand) in list {
            if max_delete.as_ref().is_some_and(|del| &stamp < del) {
                continue;
            }
            let (blob_path, remove_after) = fetch_candidate_blob(ctx, client, &cand).await?;
            let invalid = prepare(ctx, &mut cand.record, &cand.header, blob_path.as_deref());
            if remove_after {
                if let Some(path) = &blob_path {
                    let _ = disk::remove_private(path);
                }
            }
            if invalid?.is_some() {
                continue;
            }
            prepared.push((stamp, cand.record.mutation));
        }
        if !prepared.is_empty() {
            out.insert(digest, prepared);
        }
    }
    Ok(out)
}

async fn fetch_candidate_blob(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cand: &Candidate,
) -> Result<(Option<PathBuf>, bool), String> {
    let RecordFile::Put(marker) = &cand.record.file else {
        return Ok((None, false));
    };
    if let Some(spooled) = &cand.spooled_file {
        return Ok((Some(spooled.clone()), false));
    }
    let file = cand
        .body
        .file
        .as_ref()
        .ok_or("a record sets a file that its entry does not name")?;
    let sha256 = file.sha256.to_hex();
    let dest = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR)
        .join(format!("recover-{sha256}"));
    client
        .blob_get(
            &ctx.database_id,
            &sha256,
            marker.size_bytes + files::ENVELOPE_OVERHEAD,
            &dest,
        )
        .await?;
    Ok((Some(dest), true))
}
