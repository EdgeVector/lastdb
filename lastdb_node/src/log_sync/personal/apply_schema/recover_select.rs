//! Reduce per-record recovery candidates to their winning field, attachment,
//! and creator entries before downloading at most one attachment blob per record.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{FileWrite, Mutation, MutationType};
use relay_protocol::{ErrorAnswer, ErrorCode};

use super::super::apply::prepare;
use super::super::body::{RecordChange, RecordFile};
use super::super::{files, Ctx};
use super::recover::Candidate;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

enum CandidateBlob {
    Ready(Option<PathBuf>, bool),
    ReclaimedBySnapshot,
    InvalidMember,
}

/// Reduce one record's ascending post-floor compatible entries to the minimal
/// winner set (newest delete, fields, external file, inline file, and creator)
/// and fetch/verify external attachment blobs before accepting any candidate.
pub(super) async fn materialize_digest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    mut list: Vec<(ReplayStamp, Candidate)>,
) -> Result<Vec<(ReplayStamp, Mutation)>, String> {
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
        return Ok(tail
            .into_iter()
            .map(|(stamp, cand)| (stamp, cand.record.mutation))
            .collect());
    }
    let mut puts = select_file_winner(ctx, client, &mut tail, start).await?;
    let fields_idx = (start..tail.len())
        .rev()
        .find(|idx| !puts.invalid.contains(idx));
    let inline_idx = select_inline_winner(ctx, client, &mut tail, start, &mut puts).await?;
    let creator_idx = select_creator_winner(ctx, client, &mut tail, start, &mut puts).await?;
    let file_idx = puts.file_idx;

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
    Ok(prepared)
}

/// Merge snapshot-extracted entries with post-snapshot stream/spool entries by `ReplayStamp`,
/// discarding entries older than the newest delete, ordering normal writes newest-first before
/// any `replay_subslots_only` carriers, and suppressing standalone subslot-only sets when
/// `!has_ceiling` has no compatible fields winner.
pub(super) fn combine_with_snapshot(
    snap: Vec<(ReplayStamp, Mutation)>,
    stream: Vec<(ReplayStamp, Mutation)>,
    has_ceiling: bool,
) -> Vec<(ReplayStamp, Mutation)> {
    if snap.is_empty() {
        return stream;
    }
    let mut by_stamp = BTreeMap::new();
    for (stamp, mutation) in snap {
        by_stamp.insert(stamp, mutation);
    }
    for (stamp, stream_mut) in stream {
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
    if let Some(existing) = by_stamp.get_mut(&stamp) {
        let keep_file = stream_mut.file_write.is_none() && existing.file_write.is_some();
        let keep_inline = stream_mut.inline_write.is_none() && existing.inline_write.is_some();
        let prev_file = existing.file.take();
        let prev_file_write = existing.file_write.take();
        let prev_inline_write = existing.inline_write.take();
        *existing = stream_mut;
        if keep_file {
            existing.file = prev_file;
            existing.file_write = prev_file_write;
        }
        if keep_inline {
            existing.inline_write = prev_inline_write;
        }
    } else {
        by_stamp.insert(stamp, stream_mut);
    }
}

#[derive(Default)]
struct PutSelection {
    file_idx: Option<usize>,
    valid: BTreeSet<usize>,
    invalid: BTreeSet<usize>,
}

async fn select_file_winner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    start: usize,
) -> Result<PutSelection, String> {
    let mut puts = PutSelection::default();
    for idx in (start..tail.len()).rev() {
        match &tail[idx].1.record.file {
            RecordFile::Keep => {}
            RecordFile::Clear => {
                tail[idx].1.record.mutation.file_write = Some(FileWrite::Clear);
                puts.file_idx = Some(idx);
                return Ok(puts);
            }
            RecordFile::Put(_) => {
                let (blob_path, remove_after) =
                    match fetch_candidate_blob(ctx, client, &tail[idx].1).await? {
                        CandidateBlob::Ready(path, rm) => (path, rm),
                        CandidateBlob::ReclaimedBySnapshot => {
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
) -> Result<Option<usize>, String> {
    for idx in (start..tail.len()).rev() {
        if puts.invalid.contains(&idx) || !has_inline(&tail[idx].1.record) {
            continue;
        }
        if validate_non_winner_put(ctx, client, tail, idx, puts).await? {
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
) -> Result<Option<usize>, String> {
    for idx in start..tail.len() {
        if puts.invalid.contains(&idx) {
            continue;
        }
        if validate_non_winner_put(ctx, client, tail, idx, puts).await? {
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
) -> Result<bool, String> {
    if Some(idx) == puts.file_idx
        || puts.valid.contains(&idx)
        || !matches!(tail[idx].1.record.file, RecordFile::Put(_))
    {
        return Ok(true);
    }
    let (blob_path, remove_after) = match fetch_candidate_blob(ctx, client, &tail[idx].1).await? {
        CandidateBlob::Ready(path, rm) => (path, rm),
        CandidateBlob::ReclaimedBySnapshot => {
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

fn is_delete(mutation: &Mutation) -> bool {
    matches!(
        mutation.mutation_type,
        MutationType::Delete | MutationType::Purge
    )
}

fn has_inline(record: &RecordChange) -> bool {
    record.inline.is_some() || record.mutation.inline_write.is_some()
}

async fn fetch_candidate_blob(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cand: &Candidate,
) -> Result<CandidateBlob, String> {
    let RecordFile::Put(marker) = &cand.record.file else {
        return Ok(CandidateBlob::Ready(None, false));
    };
    if let Some(spooled) = &cand.spooled_file {
        return Ok(CandidateBlob::Ready(Some(spooled.clone()), false));
    }
    let Some(sha256) = cand.file_sha256.as_deref() else {
        if cand.header.node_key != ctx.owner_key() {
            return Ok(CandidateBlob::InvalidMember);
        }
        return Err("a record sets a file that its entry does not name".into());
    };
    let dest = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR)
        .join(format!("recover-{sha256}"));
    if let Err(error) = client
        .blob_get(
            &ctx.database_id,
            sha256,
            marker.size_bytes + files::ENVELOPE_OVERHEAD,
            &dest,
        )
        .await
    {
        let _ = disk::remove_private(&dest);
        if cand.snapshot_covered && is_not_found_blob_error(&error) {
            return Ok(CandidateBlob::ReclaimedBySnapshot);
        }
        if cand.header.node_key != ctx.owner_key() && is_permanent_member_blob_error(&error) {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "skipping invalid member attachment candidate during schema recovery"
            );
            return Ok(CandidateBlob::InvalidMember);
        }
        return Err(error);
    }
    Ok(CandidateBlob::Ready(Some(dest), true))
}

fn is_permanent_member_blob_error(error: &str) -> bool {
    error.starts_with("blob.get size differs from its entry") || is_not_found_blob_error(error)
}

fn is_not_found_blob_error(error: &str) -> bool {
    if !error.contains("HTTP 404") {
        return false;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|body| body.code == ErrorCode::NotFound)
}
