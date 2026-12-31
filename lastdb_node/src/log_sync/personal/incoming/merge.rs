//! Apply a run of direct writes in one commit.

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::record_value::InlineWrite;
use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::super::body;
use super::file::invalid_file_reason;
use super::{apply as entry_apply, cited, hold, verify, versions, Applied, Ctx, Cursor};

/// Outcome of attempting to apply a leading run of entries in one commit.
pub(super) enum BatchOutcome {
    /// Applied `usize` leading entries in one commit.
    Applied(usize),
    /// Fewer than two leading entries could be batched; fall back to the normal path
    /// for the first entry.
    NotBatched,
    /// Staged `usize` leading entries, but the batch transaction failed and wrote nothing;
    /// apply those entries one by one through the normal path without retrying the batch.
    Failed(usize),
}

/// The scale catch-up path is a run of ordinary direct writes of the owner, which one commit
/// applies: a commit for each of them is a disk flush for each of them. A batch never crosses
/// streams, files, or incorporated proposals. Such a write cites the creation and nothing else,
/// and leaves no row of the signed log beside the head row (`incoming_kinds::rows`).
pub(super) fn batchable(ctx: &Ctx<'_>, entry: &SignedEntry) -> bool {
    matches!(entry, SignedEntry::Data { header, body, .. }
        if body.stream == StreamKind::Direct
            && body.file.is_none()
            && body.incorporated_from.is_none()
            && header.signer == ctx.owner_key()
            && header.seen.iter().all(|id| *id == ctx.creation_entry_id))
        && hold::unknown_wrapper(entry).is_none()
}

/// Verify and stage the leading entries that one commit can apply. The batch ends before the
/// first entry that needs the normal path or cannot be prepared. If the batch transaction fails,
/// nothing is written and the caller applies the staged entries one by one through the normal
/// path, which retains precise pause, wait, and error handling.
pub(super) async fn apply_batch(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    entries: &[SignedEntry],
    applied: &mut Applied,
) -> BatchOutcome {
    let mut head = cursor.head.clone();
    let first_seq = entries[0].header().seq;
    let mut records = Vec::with_capacity(entries.len());
    let mut last = None;
    for entry in entries {
        let Some((next, record)) = stage_batch_entry(ctx, cursor, head.as_ref(), entry).await
        else {
            break;
        };
        head = Some(next.clone());
        records.push(record);
        last = Some(next);
    }
    let Some(next) = last else {
        return BatchOutcome::NotBatched;
    };
    let count = records.len();
    if count < 2 {
        return BatchOutcome::NotBatched;
    }
    // A batch that fails writes nothing. The caller then applies these entries one by one
    // through the normal path, which pauses, waits or reports the error of the entry that has it.
    if let Err(error) = entry_apply::records_at_head(
        ctx,
        &cursor.name,
        first_seq,
        &next,
        records,
        applied.paused_earlier,
    )
    .await
    {
        tracing::debug!(
            target: "lastdbd::log_sync",
            stream = %cursor.name,
            first_seq,
            %error,
            "a batch of entries was not applied; applying them one by one"
        );
        return BatchOutcome::Failed(count);
    }
    for entry in &entries[..count] {
        versions::see(&mut applied.seen, &cursor.name, entry);
    }
    cursor.head = Some(next);
    BatchOutcome::Applied(count)
}

/// Verify and prepare one batchable record entry. Returns `None` if the entry needs the normal
/// path or fails preparation, ending the batch before it.
async fn stage_batch_entry(
    ctx: &Ctx<'_>,
    cursor: &Cursor,
    head: Option<&ReplayStreamHead>,
    entry: &SignedEntry,
) -> Option<(ReplayStreamHead, entry_apply::ReplayRecord)> {
    let cites = cited::load(ctx, &entry.header().seen).await.ok()?;
    let chain_head = head.map(super::super::chain_head).transpose().ok()?;
    let verify::Verdict::Next { hash } = verify::check(
        ctx,
        &cursor.writer,
        &cursor.device,
        chain_head,
        entry,
        &cites,
    )
    .ok()?
    else {
        return None;
    };
    let SignedEntry::Data { body: data, .. } = entry else {
        return None;
    };
    let plain = ctx.sealer.open(entry.header(), &data.payload)?;
    if body::has_additive_members(&plain) || body::not_understood(&plain).is_some() {
        return None;
    }
    let accepted = body::parse(&plain).ok()?;
    let change = body::classify(&accepted).ok()?;
    if invalid_file_reason(data, &change).is_some() {
        return None;
    }
    let body::Change::Record(mut record) = change else {
        return None;
    };
    match record.file {
        body::RecordFile::Keep => {}
        body::RecordFile::Clear => {
            record.mutation.file_write = Some(fold_db::schema::types::FileWrite::Clear);
        }
        body::RecordFile::Put(_) | body::RecordFile::Missing(_) => return None,
    }
    if let Some(InlineWrite::Put(inline)) = &record.inline {
        fold_db::record_value::encode_inline_file(inline).ok()?;
    }
    record.mutation.inline_write = record.inline.take();
    let next = entry_apply::head_of(entry.header(), &hash);
    Some((
        next,
        entry_apply::ReplayRecord {
            stamp: entry_apply::stamp_of(entry.header()),
            mutation: record.mutation,
        },
    ))
}
