//! Ordered incoming-stream replay, including the direct-write batch path.

use futures::{FutureExt, StreamExt};
use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::super::body;
use super::check_ahead::{check_files, named_files};
use super::file::invalid_file_reason;
use super::gap::{Gap, ReadFailure};
use super::read_ahead::ReadAhead;
use super::{apply as entry_apply, apply_entry, cited, verify, Applied, Ctx, Cursor};
use crate::log_sync::relay::{LogReadError, RelayClient};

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
        let Some((index, entry)) = next_ordered(ctx, client, cursors).await? else {
            break;
        };
        ahead.advance(index, &cursors[index], PAGES).await;
        if cursors.len() == 1 && !applied.paused_earlier && batchable(&entry) {
            let mut entries = vec![entry.clone()];
            entries.extend(cursors[index].reader.peek_batch(89, batchable));
            if entries.len() > 1 && apply_batch(ctx, &mut cursors[index], &entries, applied).await?
            {
                for _ in 1..entries.len() {
                    cursors[index]
                        .reader
                        .pop()
                        .expect("entries were peeked before the batch applied");
                }
                continue;
            }
        }
        if !apply_entry(ctx, Some(client), &mut cursors[index], &entry, applied).await? {
            cursors[index].reader.stop();
            applied.waited = true;
            if cursors[index].reader.writer == ctx.owner_hex {
                applied.paused_earlier = true;
            }
        }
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

/// The scale catch-up path is one owner stream of ordinary direct writes. A
/// batch never crosses streams, citations, files, or incorporated proposals.
fn batchable(entry: &SignedEntry) -> bool {
    matches!(entry, SignedEntry::Data { body, .. }
        if body.stream == StreamKind::Direct
            && body.file.is_none()
            && body.incorporated_from.is_none()
            && entry.header().seen.is_empty())
}

/// Verify and stage one contiguous page together. Returning false leaves the
/// first entry to the normal path, which retains precise pause/wait handling.
async fn apply_batch(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    entries: &[SignedEntry],
    applied: &mut Applied,
) -> Result<bool, String> {
    let mut head = cursor.head.clone();
    let first_seq = entries[0].header().seq;
    let mut records = Vec::with_capacity(entries.len());
    let mut last = None;
    for entry in entries {
        let cites = cited::load(ctx, &entry.header().seen).await?;
        let checked = verify::check(
            ctx,
            &cursor.reader.writer,
            &cursor.reader.device,
            head.as_ref().map(super::super::chain_head).transpose()?,
            entry,
            &cites,
        )?;
        let verify::Verdict::Next { hash } = checked else {
            return Ok(false);
        };
        let SignedEntry::Data { body: data, .. } = entry else {
            return Ok(false);
        };
        let Some(plain) = ctx.sealer.open(entry.header(), &data.payload) else {
            return Ok(false);
        };
        if body::has_additive_members(&plain) {
            return Ok(false);
        }
        let Ok(accepted) = body::parse(&plain) else {
            return Ok(false);
        };
        let Ok(change) = body::classify(&accepted) else {
            return Ok(false);
        };
        if invalid_file_reason(data, &change).is_some() {
            return Ok(false);
        }
        let body::Change::Record(mut record) = change else {
            return Ok(false);
        };
        match record.file {
            body::RecordFile::Keep => {}
            body::RecordFile::Clear => {
                record.mutation.file_write = Some(fold_db::schema::types::FileWrite::Clear);
            }
            body::RecordFile::Put(_) | body::RecordFile::Missing(_) => return Ok(false),
        }
        record.mutation.inline_write = record.inline.take();
        let next = entry_apply::head_of(entry.header(), &hash);
        head = Some(next.clone());
        records.push(entry_apply::ReplayRecord {
            stamp: entry_apply::stamp_of(entry.header()),
            mutation: record.mutation,
        });
        last = Some((next, entry.header().seq));
    }
    let Some((next, through)) = last else {
        return Ok(false);
    };
    entry_apply::records_at_head(ctx, &cursor.name, first_seq, &next, records).await?;
    applied.entries += entries.len() as u64;
    applied.through = applied.through.max(through);
    applied.tip = applied.tip.max(through);
    cursor.head = Some(next);
    Ok(true)
}

/// Streams whose next page is read at once by [`fill_all`]. Each page fetches its segments.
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
    let results: Vec<(usize, Result<(), LogReadError>)> =
        futures::stream::iter(reads).buffered(PAGES).collect().await;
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
