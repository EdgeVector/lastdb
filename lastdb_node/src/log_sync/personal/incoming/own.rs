//! This device's own stream in the receive path: whether a store is behind what the relay kept,
//! and the apply of the entries its spool holds (`catch_up`).

use std::time::Duration;

use super::super::{member_streams, Ctx};
use super::{apply_entry, Applied, Cursor, Gap, Probe};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::log_sync::stream_reader::StreamReader;

/// The spool is read this many entries at a time.
const SPOOL_PAGE: u32 = relay_protocol::MAX_BATCH_U32;

/// Only an initial startup probe uses the short deadline. Rechecking a known
/// gap uses normal relay and object transfer limits, even on a slow link.
async fn within<F: std::future::Future>(each: Option<Duration>, request: F) -> Option<F::Output> {
    match each {
        Some(limit) => tokio::time::timeout(limit, request).await.ok(),
        None => Some(request.await),
    }
}

/// Whether a stream that a turn of this database reads stands below what the relay kept after
/// a snapshot or is missing a segment. Nothing is applied. It asks for the
/// stream heads, and for one entry of each stream this store is behind on. The owner's streams
/// come first, because a sweep drops their entries with every snapshot; then the streams of
/// the members that propose.
///
/// `each` is how long the relay has for one answer. `Probe::TimedOut` when one answer did not come in
/// that time. The time is for one answer and not for all of them: the relay lists the streams
/// of one writer in one call, so a database with many members takes many calls, and a relay
/// that answers each of them is asked to the end.
pub(in crate::log_sync::personal) async fn reads_behind(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    each: Option<Duration>,
    include_own: bool,
) -> Result<Probe, String> {
    let members = member_streams::members(ctx).await?;
    let owner = std::slice::from_ref(&ctx.owner_hex);
    for writers in [owner, members.as_slice()] {
        let mut streams = Vec::new();
        for writer in writers {
            let listing = client.streams(&ctx.database_id, writer);
            let Some(listed) = within(each, listing).await else {
                return Ok(Probe::TimedOut);
            };
            streams.extend(listed?);
        }
        match behind_on(ctx, client, &streams, each, include_own).await? {
            Probe::Current => {}
            answer => return Ok(answer),
        }
    }
    Ok(Probe::Current)
}

/// [`reads_behind`] for the listed streams of some writers.
async fn behind_on(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    each: Option<Duration>,
    include_own: bool,
) -> Result<Probe, String> {
    let read: Vec<&RelayStream> = streams
        .iter()
        .filter(|stream| {
            !((!include_own && stream.is(&ctx.node_hex, &ctx.device_hex))
                || stream.is(&ctx.owner_hex, &ctx.creation_device_hex)
                || stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex))
        })
        .collect();
    if read.is_empty() {
        return Ok(Probe::Current);
    }
    let names: Vec<String> = read.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (stream, head) in read.iter().zip(heads) {
        if head.as_ref().is_some_and(|held| held.paused) {
            continue;
        }
        let held = head.map_or(0, |held| held.seq);
        if stream.head_seq <= held {
            continue;
        }
        let mut reader = StreamReader::new(
            &stream.writer,
            &stream.stream,
            held + 1,
            Some(stream.head_seq),
        );
        let next = reader.fill_page(&ctx.database_id, client, 1);
        match within(each, next).await {
            None => return Ok(Probe::TimedOut),
            Some(Err(error)) => return Ok(Probe::Behind(Gap::from_read(&reader, error)?)),
            Some(Ok(())) => {}
        }
    }
    Ok(Probe::Current)
}

/// Apply the entries of this device's own stream that its spool holds after the own head row,
/// through `through`, as the entries of any stream are applied: verified against the head
/// row, with the stamp of the entry, and the head row moves with each. A store restored from
/// another device's snapshot holds the spool again and not yet what its entries wrote.
pub(in crate::log_sync::personal) async fn apply_spooled(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), String> {
    let mut cursor = Cursor {
        // Nothing is read from the relay: the range is empty.
        reader: StreamReader::new(&ctx.node_hex, &ctx.device_hex, 1, Some(0)),
        name: ctx.own_stream.clone(),
        head: ctx.own_head().await?,
        spooled: None,
        checked: super::check_ahead::Checked::default(),
    };
    let mut applied = Applied::default();
    loop {
        let after = cursor.head.as_ref().map_or(0, |head| head.seq);
        if after >= through || cursor.head.as_ref().is_some_and(|head| head.paused) {
            return Ok(());
        }
        let runtime = std::sync::Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, SPOOL_PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            return Err(
                "the spool holds fewer entries of this device than its stream names".into(),
            );
        }
        for item in page.items {
            if item.sequence > through {
                return Ok(());
            }
            let entry = mutation_log::SignedEntry::from_frame(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            cursor.spooled = item.file.map(|file| file.path);
            if !apply_entry(ctx, Some(client), &mut cursor, &entry, &mut applied).await? {
                return Err(
                    "an entry this device signed cites an entry the restored store does not hold yet"
                        .into(),
                );
            }
            if cursor.head.as_ref().is_some_and(|head| head.paused) || !applied.held.is_empty() {
                return Ok(());
            }
        }
    }
}
