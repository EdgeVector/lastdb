//! Ordered incoming-stream replay, including the direct-write batch path.

use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::record_value::InlineWrite;
use futures::{FutureExt, StreamExt};
use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::super::body;
use super::check_ahead::{check_files, named_files};
use super::file::invalid_file_reason;
use super::gap::{Gap, ReadFailure};
use super::read_ahead::ReadAhead;
use super::{
    apply as entry_apply, apply_entry, cited, hold, verify, versions, Applied, Ctx, Cursor,
};
use crate::log_sync::relay::{LogReadError, RelayClient, CALLS_AT_ONCE};

/// Apply the entries of the cursors in merge order.
pub(super) async fn apply(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursors: &mut [Cursor],
    applied: &mut Applied,
) -> Result<(), ReadFailure> {
    let mut ahead = ReadAhead::new(ctx, client, cursors.len());
    loop {
        ahead.hand_over(cursors).await;
        let Some((index, entry)) = ahead.beside(next_ordered(ctx, client, cursors)).await? else {
            break;
        };
        ahead.start(index, &cursors[index], PAGES);
        if !applied.paused_earlier && batchable(ctx, &entry) {
            // Every other stream has its next entry buffered, or has ended. What is before the
            // first of them in merge order would be applied next, one by one.
            let others = cursors.iter().enumerate().filter(|(at, _)| *at != index);
            let next_other = others.filter_map(|(_, cursor)| cursor.reader.front()).min();
            let mut entries = vec![entry.clone()];
            entries.extend(cursors[index].reader.peek_batch(89, |entry| {
                let h = entry.header();
                let order = (h.time_ms, h.signer, h.stream, h.seq);
                next_other.is_none_or(|other| order < other) && batchable(ctx, entry)
            }));
            if entries.len() > 1 {
                match ahead
                    .beside(apply_batch(ctx, &mut cursors[index], &entries, applied))
                    .await
                {
                    BatchOutcome::Applied(batched) => {
                        for _ in 1..batched {
                            cursors[index]
                                .reader
                                .pop()
                                .expect("entries were peeked before the batch applied");
                        }
                        continue;
                    }
                    BatchOutcome::NotBatched => {}
                    BatchOutcome::Failed(failed_count) => {
                        apply_failed_batch(
                            ctx,
                            client,
                            &mut ahead,
                            &mut cursors[index],
                            (&entry, failed_count),
                            applied,
                        )
                        .await?;
                        if applied.database_held() {
                            for cursor in cursors.iter_mut() {
                                cursor.reader.stop();
                            }
                            return Ok(());
                        }
                        continue;
                    }
                }
            }
        }
        apply_one(
            ctx,
            client,
            &mut ahead,
            &mut cursors[index],
            &entry,
            applied,
        )
        .await?;
        // A stream of the owner that waits at an entry this build does not understand holds
        // the whole database: nothing later of any stream is applied.
        if applied.database_held() {
            for cursor in cursors.iter_mut() {
                cursor.reader.stop();
            }
            return Ok(());
        }
    }
    Ok(())
}

/// Apply the entries of a failed batch one by one through the normal path.
async fn apply_failed_batch(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    ahead: &mut ReadAhead<'_>,
    cursor: &mut Cursor,
    (first, count): (&SignedEntry, usize),
    applied: &mut Applied,
) -> Result<(), ReadFailure> {
    if !apply_one(ctx, client, ahead, cursor, first, applied).await? {
        return Ok(());
    }
    for _ in 1..count {
        let Some(next_entry) = cursor.reader.pop() else {
            break;
        };
        if !apply_one(ctx, client, ahead, cursor, &next_entry, applied).await? {
            break;
        }
    }
    Ok(())
}

/// Apply one entry through the normal path, recording waits on `applied`.
/// Returns `true` when the cursor was not stopped by a wait, pause, or hold.
async fn apply_one(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    ahead: &mut ReadAhead<'_>,
    cursor: &mut Cursor,
    entry: &SignedEntry,
    applied: &mut Applied,
) -> Result<bool, ReadFailure> {
    let next = apply_entry(ctx, Some(client), cursor, entry, applied);
    if !ahead.beside(next).await? {
        cursor.reader.stop();
        applied.waited = true;
        if cursor.reader.writer == ctx.owner_hex {
            applied.paused_earlier = true;
        }
        return Ok(false);
    }
    Ok(!applied.database_held() && !cursor.head.as_ref().is_some_and(|head| head.paused))
}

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
        last = Some((next, entry.header().seq));
    }
    let Some((next, through)) = last else {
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
    applied.entries += count as u64;
    applied.through = applied.through.max(through);
    applied.tip = applied.tip.max(through);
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
        &cursor.reader.writer,
        &cursor.reader.device,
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

/// Streams that read ahead at once. Each page fetches its segments.
const PAGES: usize = 4;

/// Read the next page of every stream that has none buffered. No page depends on another, and a
/// database with many devices or members has many streams, so they do not wait for each other.
/// The error of the first stream that failed is returned.
async fn fill_all(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursors: &mut [Cursor],
) -> Result<(), ReadFailure> {
    if !cursors.iter().any(|cursor| cursor.reader.needs_page()) {
        return Ok(());
    }
    // Made and boxed before the stream: see `RelayClient::read_page`.
    let mut reads = Vec::new();
    for (index, cursor) in cursors.iter_mut().enumerate() {
        if cursor.reader.needs_page() {
            reads.push(fill_one(ctx, client, index, cursor).boxed());
        }
    }
    let results: Vec<(usize, Result<(), LogReadError>)> = futures::stream::iter(reads)
        .buffered(CALLS_AT_ONCE)
        .collect()
        .await;
    for (index, result) in results {
        if let Err(error) = result {
            let reader = &cursors[index].reader;
            return Err(ReadFailure::Missing(Gap::from_read(reader, error)?));
        }
    }
    Ok(())
}

async fn fill_one(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    index: usize,
    cursor: &mut Cursor,
) -> (usize, Result<(), LogReadError>) {
    // The files of a page that was read ahead are checked already.
    let checked = cursor.reader.has_given();
    let read = cursor.reader.fill(&ctx.database_id, client).await;
    if read.is_ok() && !checked {
        let page = cursor.reader.peek_batch(usize::MAX, |_| true);
        let files = named_files(ctx, client, page.iter());
        cursor.checked = check_files(ctx, client, files).await;
    }
    (index, read)
}

/// Read all available streams in signed time order. Return the exact gap to the caller.
async fn next_ordered(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursors: &mut [Cursor],
) -> Result<Option<(usize, SignedEntry)>, ReadFailure> {
    fill_all(ctx, client, cursors).await?;
    let mut earliest = None;
    for (index, cursor) in cursors.iter().enumerate() {
        if let Some(order) = cursor.reader.front() {
            let candidate = (order, index);
            earliest = Some(earliest.map_or(candidate, |held| std::cmp::min(held, candidate)));
        }
    }
    Ok(earliest.and_then(|(_, index)| cursors[index].reader.pop().map(|entry| (index, entry))))
}
