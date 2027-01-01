//! Apply verified direct-R2 files through the existing atomic mutation path.

use cloud_log_storage::{BundleCursor, DecodedBundle};
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use mutation_log::SignedEntry;

use super::super::{outgoing, versions};
use super::merge::{apply_batch, batchable, BatchOutcome};
use super::{apply_entry, Applied, Checked, Cursor};
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::RelayClient;

/// Apply consecutive files of one writer, and return how many of them are now in the native store
/// completely. Only the suffix that is not committed yet is applied. A blocked entry ends the
/// run: its file and the later ones are not counted.
///
/// `client` calls the relay that holds the attachments. `checked` holds the attachments of
/// these files that this relay said it holds.
pub(in crate::log_sync) async fn apply_direct_files(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    files: Vec<DecodedBundle>,
    checked: Checked,
) -> Result<usize, String> {
    let ends: Vec<BundleCursor> = files.iter().map(DecodedBundle::next).collect();
    let entries: Vec<_> = files.into_iter().flat_map(|file| file.entries).collect();
    // The store holds every entry of these files already.
    let Some(first) = entries.first() else {
        return Ok(ends.len());
    };
    let header = first.header();
    let writer = header.signer.to_hex();
    let stream = header.stream.to_hex();
    if header.database_id != ctx.database {
        return Err("direct R2 proof accepts only the selected database".into());
    }
    let name = format!("{writer}:{stream}");
    let head = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(std::slice::from_ref(&name))
        .await
        .map_err(|_| "cannot read the native direct R2 replay head")?
        .pop()
        .flatten();
    if head.as_ref().is_some_and(|head| head.paused) {
        return Ok(0);
    }
    let skip = committed(&entries, head.as_ref())?;
    if skip == entries.len() {
        return Ok(ends.len());
    }
    let mut cursor = Cursor {
        writer,
        device: stream,
        name,
        head,
        checked,
    };
    // Independent R2 files have no global ordering. A declaration may be in
    // a different stream's next file. Defer missing schemas without consuming
    // the file.
    let mut applied = Applied {
        paused_earlier: true,
        ..Applied::default()
    };
    let at = apply_direct_entries(ctx, client, &mut cursor, &entries, skip, &mut applied).await?;
    if !applied.seen.is_empty() {
        let versions = versions::record(ctx, Some(&applied.seen)).await;
        ctx.host
            .cloud_sync
            .record_versions(&ctx.database_id, versions, outgoing::owned(ctx));
    }
    let through = cursor.head.as_ref().map_or(0, |head| head.seq);
    let complete = ends
        .iter()
        .take_while(|end| end.next_mutation_seq <= through.saturating_add(1))
        .count();
    if at == entries.len()
        && !ends.last().is_some_and(|end| {
            end.next_mutation_seq == through.saturating_add(1)
                && cursor
                    .head
                    .as_ref()
                    .is_some_and(|head| head.hash == end.previous.to_hex())
        })
    {
        return Err("native store did not confirm the complete direct R2 files".into());
    }
    Ok(complete)
}

/// Apply the entries that this device signed and no log holds, in order, to a store that came
/// from a snapshot. Every one of them, or an error.
pub(in crate::log_sync) async fn apply_own(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    entries: &[SignedEntry],
) -> Result<(), String> {
    let head = ctx.own_head().await?;
    let skip = committed(entries, head.as_ref())?;
    let mut cursor = Cursor {
        writer: ctx.identity.signer.to_hex(),
        device: ctx.device_hex.clone(),
        name: ctx.own_stream.clone(),
        head,
        checked: Checked::default(),
    };
    let mut applied = Applied {
        paused_earlier: true,
        ..Applied::default()
    };
    let at = apply_direct_entries(ctx, client, &mut cursor, entries, skip, &mut applied).await?;
    if at < entries.len()
        || !applied.held.is_empty()
        || cursor.head.as_ref().is_some_and(|head| head.paused)
    {
        return Err("a write of this device does not fit the newest snapshot".into());
    }
    Ok(())
}

/// Apply `entries[skip..]` in order, batching runs of owner writes and falling back to single-entry
/// replay on failure. Returns the index after the last applied entry.
async fn apply_direct_entries(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    entries: &[SignedEntry],
    skip: usize,
    applied: &mut Applied,
) -> Result<usize, String> {
    let mut at = skip;
    while let Some(entry) = entries.get(at) {
        let rest = entries[at..].iter().take(relay_protocol::MAX_BATCH);
        let run = rest.take_while(|entry| batchable(ctx, entry)).count();
        if run > 1 {
            let batch = &entries[at..at + run];
            match apply_batch(ctx, cursor, batch, applied).await {
                BatchOutcome::Applied(count) => {
                    at += count;
                    continue;
                }
                BatchOutcome::NotBatched => {}
                BatchOutcome::Failed(count) => {
                    let mut stopped = false;
                    for one in &entries[at..at + count] {
                        if !apply_entry(ctx, Some(client), cursor, one, applied).await?
                            || cursor.head.as_ref().is_some_and(|head| head.paused)
                            || !applied.held.is_empty()
                        {
                            stopped = true;
                            break;
                        }
                        at += 1;
                    }
                    if stopped {
                        break;
                    }
                    continue;
                }
            }
        }
        if !apply_entry(ctx, Some(client), cursor, entry, applied).await?
            || cursor.head.as_ref().is_some_and(|head| head.paused)
            || !applied.held.is_empty()
        {
            break;
        }
        at += 1;
    }
    Ok(at)
}

/// How many of `entries` the native store holds already, checked against its head.
fn committed(entries: &[SignedEntry], head: Option<&ReplayStreamHead>) -> Result<usize, String> {
    let header = entries.first().ok_or("direct R2 bundle is empty")?.header();
    let held = head.map_or(0, |head| head.seq);
    let before = header
        .seq
        .checked_sub(1)
        .ok_or("zero direct R2 mutation sequence")?;
    if held == before {
        if head.is_some_and(|head| head.hash != header.prev.to_hex()) {
            return Err("direct R2 first mutation does not follow the native head".into());
        }
        return Ok(0);
    }
    // One commit can hold several files, and the node can stop before it saves the file cursor.
    // The file that ends at the native head, or holds it, is checked against its hash.
    if entries.last().is_some_and(|last| last.header().seq < held) {
        return Ok(entries.len());
    }
    let (at, entry) = entries
        .iter()
        .enumerate()
        .find(|(_, entry)| entry.header().seq == held)
        .ok_or("the native replay position is outside this direct R2 file")?;
    if head.is_none_or(|head| head.hash != entry.id().to_hex()) {
        return Err("the native replay hash conflicts with the direct R2 file".into());
    }
    Ok(at + 1)
}
