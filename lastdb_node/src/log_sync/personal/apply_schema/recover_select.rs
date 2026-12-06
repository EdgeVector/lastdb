//! Reduce per-record recovery candidates to their winning field, attachment,
//! and creator entries before downloading at most one attachment blob per record.

use std::collections::BTreeSet;
use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{FileWrite, Mutation, MutationType};

use super::super::apply::prepare;
use super::super::body::{RecordChange, RecordFile};
use super::super::{files, Ctx};
use super::recover::Candidate;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Reduce one record's ascending post-floor compatible entries to the minimal
/// winner set (newest delete, fields, external file, inline file, and creator)
/// and fetch/verify at most the single winning external attachment blob.
pub(super) async fn materialize_digest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    mut list: Vec<(ReplayStamp, Candidate)>,
) -> Result<Vec<(ReplayStamp, Mutation)>, String> {
    let del_idx = list
        .iter()
        .rposition(|(_, cand)| is_delete(&cand.record.mutation));
    let mut tail = match del_idx {
        Some(idx) => list.split_off(idx),
        None => list,
    };
    let start = usize::from(del_idx.is_some());
    if start == tail.len() {
        return Ok(tail
            .into_iter()
            .map(|(stamp, cand)| (stamp, cand.record.mutation))
            .collect());
    }
    let (file_idx, invalid_put) = select_file_winner(ctx, client, &mut tail, start).await?;
    let fields_idx = (start..tail.len())
        .rev()
        .find(|idx| !invalid_put.contains(idx));
    let inline_idx = (start..tail.len())
        .rev()
        .find(|idx| !invalid_put.contains(idx) && has_inline(&tail[*idx].1.record));
    let creator_idx = (start..tail.len()).find(|idx| !invalid_put.contains(idx));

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

async fn select_file_winner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    tail: &mut [(ReplayStamp, Candidate)],
    start: usize,
) -> Result<(Option<usize>, BTreeSet<usize>), String> {
    let mut invalid_put = BTreeSet::new();
    for idx in (start..tail.len()).rev() {
        match &tail[idx].1.record.file {
            RecordFile::Keep => {}
            RecordFile::Clear => {
                tail[idx].1.record.mutation.file_write = Some(FileWrite::Clear);
                return Ok((Some(idx), invalid_put));
            }
            RecordFile::Put(_) => {
                let (blob_path, remove_after) =
                    fetch_candidate_blob(ctx, client, &tail[idx].1).await?;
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
                    return Ok((Some(idx), invalid_put));
                }
                invalid_put.insert(idx);
            }
        }
    }
    Ok((None, invalid_put))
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
