//! Reduce per-record recovery candidates to their winning field, attachment,
//! and creator entries before retaining their attachment references.

use std::collections::{BTreeMap, BTreeSet};

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{FileWrite, Mutation};

use super::super::apply::prepare;
use super::super::body::{RecordChange, RecordFile};
use super::super::Ctx;
use super::recover::Candidate;
use super::recover_blob::{
    fetch_candidate_blob, is_delete, snap_carries_swept_file, CandidateBlob, MaterializedStream,
};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Reduce one record's ascending post-floor compatible entries to the minimal
/// winner set (newest delete, fields, external file, inline file, and creator)
/// and verify attachment references before accepting any candidate.
pub(super) async fn materialize_digest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    mut list: Vec<(ReplayStamp, Candidate)>,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<MaterializedStream, String> {
    let del_idx = list
        .iter()
        .rposition(|(_, cand)| is_delete(&cand.record.mutation));
    let mut tail = if let Some(idx) = del_idx {
        list.split_off(idx)
    } else {
        list
    };
    let start = usize::from(del_idx.is_some());
    if start == tail.len() {
        return Ok(MaterializedStream {
            entries: tail
                .into_iter()
                .map(|(stamp, cand)| (stamp, cand.record.mutation))
                .collect(),
            swept_file_stamp: None,
        });
    }
    let mut puts = select_file_winner(ctx, client, &mut tail, start, snap).await?;
    let fields_idx = (start..tail.len())
        .rev()
        .find(|idx| !puts.invalid.contains(idx));
    let inline_idx = select_inline_winner(ctx, client, &mut tail, start, &mut puts, snap).await?;
    let creator_idx = select_creator_winner(ctx, client, &mut tail, start, &mut puts, snap).await?;
    let file_idx = puts.file_idx;
    let swept_file_stamp = puts.swept_file_stamp;

    let mut chosen = BTreeSet::new();
    for idx in [fields_idx, file_idx, inline_idx, creator_idx]
        .into_iter()
        .flatten()
    {
        chosen.insert(idx);
    }

    let mut slots: Vec<Option<(ReplayStamp, Candidate)>> = tail.into_iter().map(Some).collect();
    let mut prepared = Vec::with_capacity(chosen.len() + start);
    if del_idx.is_some() {
        if let Some((stamp, cand)) = slots[0].take() {
            prepared.push((stamp, cand.record.mutation));
        }
    }
    // Replay newest-first after any max delete so winning fields/files land
    // before a file-stripped creator entry lowers `created_by`.
    for idx in chosen.into_iter().rev() {
        let Some((stamp, mut cand)) = slots[idx].take() else {
            continue;
        };
        let mut mutation = cand.record.mutation;
        if Some(idx) != file_idx {
            mutation.file = None;
            mutation.file_write = None;
        }
        if Some(idx) == inline_idx {
            if mutation.inline_write.is_none() {
                mutation.inline_write = cand.record.inline.take();
            }
        } else {
            mutation.inline_write = None;
        }
        prepared.push((stamp, mutation));
    }
    Ok(MaterializedStream {
        entries: prepared,
        swept_file_stamp,
    })
}

/// Merge snapshot-extracted entries with post-snapshot stream/spool entries by `ReplayStamp`,
/// discarding entries older than the newest delete, requiring a snapshot-verified file carrier
/// when the stream winner relied on a snapshot-swept blob, ordering normal writes
/// newest-first before any `replay_subslots_only` carriers, and suppressing standalone
/// subslot-only sets when `!has_ceiling` has no compatible fields winner.
pub(super) fn combine_with_snapshot(
    snap: Vec<(ReplayStamp, Mutation)>,
    mut stream: MaterializedStream,
    has_ceiling: bool,
) -> Vec<(ReplayStamp, Mutation)> {
    if let Some(ref req_stamp) = stream.swept_file_stamp {
        if !snap_carries_swept_file(&snap, &stream.entries, req_stamp) {
            stream.entries.retain(|(_, m)| is_delete(m));
        }
    }
    if snap.is_empty() {
        return stream.entries;
    }
    let mut by_stamp = BTreeMap::new();
    for (stamp, mutation) in snap {
        by_stamp.insert(stamp, mutation);
    }
    for (stamp, stream_mut) in stream.entries {
        merge_same_stamp(&mut by_stamp, stamp, stream_mut);
    }
    let max_del = by_stamp
        .iter()
        .rev()
        .find(|(_, m)| is_delete(m))
        .map(|(s, _)| s.clone());
    let mut out = Vec::new();
    if let Some(ref del_stamp) = max_del {
        if let Some(del_mut) = by_stamp.remove(del_stamp) {
            out.push((del_stamp.clone(), del_mut));
        }
    }
    let mut normal = Vec::new();
    let mut subslots = Vec::new();
    for (stamp, mutation) in by_stamp.into_iter().rev() {
        if max_del.as_ref().is_none_or(|del_stamp| &stamp > del_stamp) {
            if mutation.replay_subslots_only {
                subslots.push((stamp, mutation));
            } else {
                normal.push((stamp, mutation));
            }
        }
    }
    if normal.is_empty() && !has_ceiling {
        return out;
    }
    out.extend(normal);
    out.extend(subslots);
    out
}

fn merge_same_stamp(
    by_stamp: &mut BTreeMap<ReplayStamp, Mutation>,
    stamp: ReplayStamp,
    stream_mut: Mutation,
) {
    let mut stamp = stamp;
    let mut merged = stream_mut;
    if let Some((snap_stamp, existing)) = by_stamp.remove_entry(&stamp) {
        // An equal ordering stamp can carry a different binding. The
        // snapshot has already been annotated with later repairs.
        if existing.file_write.is_some()
            && (merged.file_write.is_none()
                || snap_stamp.has_repair_source()
                || matches!(existing.file_write, Some(FileWrite::Missing)))
        {
            merged.file = existing.file;
            merged.file_write = existing.file_write;
            stamp = snap_stamp;
        }
        if merged.inline_write.is_none() {
            merged.inline_write = existing.inline_write;
        }
    }
    by_stamp.insert(stamp, merged);
}

#[derive(Default)]
struct PutSelection {
    file_idx: Option<usize>,
    swept_file_stamp: Option<ReplayStamp>,
    valid: BTreeSet<usize>,
    invalid: BTreeSet<usize>,
}

async fn select_file_winner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    start: usize,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<PutSelection, String> {
    let mut puts = PutSelection::default();
    for idx in (start..tail.len()).rev() {
        match &tail[idx].1.record.file {
            RecordFile::Keep => {}
            RecordFile::Missing(_) | RecordFile::Clear => {
                let record = &mut tail[idx].1.record;
                if let RecordFile::Missing(marker) = &record.file {
                    record.mutation.file = Some(marker.clone());
                    record.mutation.file_write = Some(FileWrite::Missing);
                } else {
                    record.mutation.file_write = Some(FileWrite::Clear);
                }
                puts.file_idx = Some(idx);
                return Ok(puts);
            }
            RecordFile::Put(_) => {
                let (blob_path, remove_after) =
                    match fetch_candidate_blob(ctx, client, &mut tail[idx], snap).await? {
                        CandidateBlob::Ready(path, rm) => (path, rm),
                        CandidateBlob::SweepedBySnapshot => {
                            puts.swept_file_stamp = Some(tail[idx].0.clone());
                            puts.valid.insert(idx);
                            return Ok(puts);
                        }
                        CandidateBlob::InvalidMember => {
                            puts.invalid.insert(idx);
                            continue;
                        }
                    };
                let invalid = prepare(
                    ctx,
                    &mut tail[idx].1.record,
                    &tail[idx].1.header,
                    blob_path.as_deref(),
                );
                if remove_after {
                    if let Some(path) = &blob_path {
                        let _ = disk::remove_private(path);
                    }
                }
                if invalid?.is_none() {
                    puts.file_idx = Some(idx);
                    puts.valid.insert(idx);
                    return Ok(puts);
                }
                puts.invalid.insert(idx);
            }
        }
    }
    Ok(puts)
}

async fn select_inline_winner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    start: usize,
    puts: &mut PutSelection,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<Option<usize>, String> {
    for idx in (start..tail.len()).rev() {
        if puts.invalid.contains(&idx) || !has_inline(&tail[idx].1.record) {
            continue;
        }
        if validate_non_winner_put(ctx, client, tail, idx, puts, snap).await? {
            return Ok(Some(idx));
        }
    }
    Ok(None)
}

async fn select_creator_winner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    start: usize,
    puts: &mut PutSelection,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<Option<usize>, String> {
    for idx in start..tail.len() {
        if puts.invalid.contains(&idx) {
            continue;
        }
        if validate_non_winner_put(ctx, client, tail, idx, puts, snap).await? {
            return Ok(Some(idx));
        }
    }
    Ok(None)
}

async fn validate_non_winner_put(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    idx: usize,
    puts: &mut PutSelection,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<bool, String> {
    if Some(idx) == puts.file_idx
        || puts.valid.contains(&idx)
        || !matches!(tail[idx].1.record.file, RecordFile::Put(_))
    {
        return Ok(true);
    }
    let (blob_path, remove_after) =
        match fetch_candidate_blob(ctx, client, &mut tail[idx], snap).await? {
            CandidateBlob::Ready(path, rm) => (path, rm),
            CandidateBlob::SweepedBySnapshot => {
                puts.valid.insert(idx);
                return Ok(true);
            }
            CandidateBlob::InvalidMember => {
                puts.invalid.insert(idx);
                return Ok(false);
            }
        };
    let invalid = prepare(
        ctx,
        &mut tail[idx].1.record,
        &tail[idx].1.header,
        blob_path.as_deref(),
    );
    if remove_after {
        if let Some(path) = &blob_path {
            let _ = disk::remove_private(path);
        }
    }
    if invalid?.is_none() {
        puts.valid.insert(idx);
        Ok(true)
    } else {
        puts.invalid.insert(idx);
        Ok(false)
    }
}

fn has_inline(record: &RecordChange) -> bool {
    record.inline.is_some() || record.mutation.inline_write.is_some()
}

/// A record restored from a snapshot can arrive without a replayed notice.
pub(super) fn protect_missing(
    ctx: &super::super::Ctx<'_>,
    out: &super::recover::RecoveredRecords,
) -> Result<(), String> {
    if out
        .values()
        .flatten()
        .any(|(stamp, _)| stamp.has_repair_source())
    {
        super::super::attachment_missing::protect_repair(ctx)?;
    } else if out
        .values()
        .flatten()
        .any(|(_, m)| m.file.as_ref().is_some_and(|file| file.missing))
    {
        super::super::attachment_links::protect_missing(ctx)?;
    }
    Ok(())
}
