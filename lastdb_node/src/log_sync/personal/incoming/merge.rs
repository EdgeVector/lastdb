//! Ordered incoming-stream replay, including the direct-write batch path.

use mutation_log::{SealOpener, SignedEntry, StreamKind};

use super::super::body;
use super::file::invalid_file_reason;
use super::{apply as entry_apply, apply_entry, cited, verify, Applied, Ctx, Cursor};
use crate::log_sync::relay::RelayClient;

/// Apply the entries of the cursors in merge order.
pub(super) async fn apply(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursors: &mut [Cursor],
    applied: &mut Applied,
) -> Result<(), String> {
    while let Some((index, entry)) =
        crate::log_sync::stream_reader::next_ordered(&ctx.database_id, client, cursors, |cursor| {
            &mut cursor.reader
        })
        .await?
    {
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
        if !apply_entry(ctx, client, &mut cursors[index], &entry, applied).await? {
            cursors[index].reader.stop();
            applied.waited = true;
            if cursors[index].reader.writer == ctx.publisher_hex {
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
            && entry.header().seen_heads.is_empty())
}

/// Verify and stage one contiguous page together. Returning false leaves the
/// first entry to the normal path, which retains precise freeze/wait handling.
async fn apply_batch(
    ctx: &Ctx<'_>,
    cursor: &mut Cursor,
    entries: &[SignedEntry],
    applied: &mut Applied,
) -> Result<bool, String> {
    let mut head = cursor.head.clone();
    let first_seq = entries[0].header().writer_seq;
    let mut records = Vec::with_capacity(entries.len());
    let mut last = None;
    for entry in entries {
        let cites = cited::load(ctx, &entry.header().seen_heads).await?;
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
            body::RecordFile::Put(_) => return Ok(false),
        }
        record.mutation.inline_write = record.inline.take();
        let next = entry_apply::head_of(entry.header(), &hash);
        head = Some(next.clone());
        records.push(entry_apply::ReplayRecord {
            stamp: entry_apply::stamp_of(entry.header()),
            mutation: record.mutation,
        });
        last = Some((next, entry.header().writer_seq));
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
