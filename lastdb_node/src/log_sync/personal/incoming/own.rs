//! This device's own stream in the receive path: whether a store is behind what the relay kept,
//! and the apply of the entries its spool holds (`catch_up`).

use std::time::Duration;

use mutation_log::SignedEntry;

use super::super::database::GrantSource;
use super::super::{member_streams, Ctx};
use super::{apply_entry, Applied, Cursor};
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream, BEHIND_THE_TRIM};
use crate::log_sync::stream_reader::StreamReader;

/// The spool is read this many entries at a time.
const SPOOL_PAGE: u32 = 90;

/// Whether a stream that a turn of this database reads stands below what the relay kept after
/// a snapshot: the read of its next entry answers 410. Nothing is applied. It asks for the
/// stream heads, and for one entry of each stream this store is behind on. The owner's streams
/// come first, because a sweep drops their entries with every snapshot; then the streams of
/// the members that propose.
///
/// `each` is how long the relay has for one answer. `Ok(None)` when one answer did not come in
/// that time. The time is for one answer and not for all of them: the relay lists the streams
/// of one writer in one call, so a database with many members takes many calls, and a relay
/// that answers each of them is asked to the end.
pub(in crate::log_sync::personal) async fn reads_behind(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    each: Duration,
) -> Result<Option<bool>, String> {
    let members = match ctx.grants {
        GrantSource::StoreRows => member_streams::members(ctx).await?,
        GrantSource::OwnerOnly => Vec::new(),
    };
    let owner = std::slice::from_ref(&ctx.publisher_hex);
    for writers in [owner, members.as_slice()] {
        let mut streams = Vec::new();
        for writer in writers {
            let listing = client.streams(&ctx.database_id, writer);
            let Ok(listed) = tokio::time::timeout(each, listing).await else {
                return Ok(None);
            };
            streams.extend(listed?);
        }
        match behind_on(ctx, client, &streams, each).await? {
            Some(false) => {}
            answer => return Ok(answer),
        }
    }
    Ok(Some(false))
}

/// [`reads_behind`] for the listed streams of some writers.
async fn behind_on(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    each: Duration,
) -> Result<Option<bool>, String> {
    let read: Vec<&RelayStream> = streams
        .iter()
        .filter(|stream| {
            !(stream.is(&ctx.node_hex, &ctx.device_hex)
                || stream.is(&ctx.publisher_hex, &ctx.birth_device_hex)
                || stream.is(&ctx.publisher_hex, &ctx.snapshot_device_hex))
        })
        .collect();
    if read.is_empty() {
        return Ok(Some(false));
    }
    let names: Vec<String> = read.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (stream, head) in read.iter().zip(heads) {
        if head.as_ref().is_some_and(|held| held.frozen) {
            continue;
        }
        let held = head.map_or(0, |held| held.seq);
        if stream.head_seq <= held {
            continue;
        }
        let next = client.read(
            &ctx.database_id,
            &stream.writer,
            Some(&stream.device_id),
            held + 1,
            None,
            1,
        );
        match tokio::time::timeout(each, next).await {
            Err(_) => return Ok(None),
            Ok(Err(error)) if error.contains(BEHIND_THE_TRIM) => return Ok(Some(true)),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(_)) => {}
        }
    }
    Ok(Some(false))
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
    };
    let mut applied = Applied::default();
    loop {
        let after = cursor.head.as_ref().map_or(0, |head| head.seq);
        if after >= through || cursor.head.as_ref().is_some_and(|head| head.frozen) {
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
            let entry: SignedEntry = serde_json::from_slice(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            cursor.spooled = item.file.map(|file| file.path);
            if !apply_entry(ctx, client, &mut cursor, &entry, &mut applied).await? {
                return Err(
                    "an entry this device signed cites an entry the restored store does not hold yet"
                        .into(),
                );
            }
            if cursor.head.as_ref().is_some_and(|head| head.frozen) {
                return Ok(());
            }
        }
    }
}
