//! Required pull streams of one listing, and the observation taken after that pull.

use super::incoming::Applied;
use super::Ctx;
use crate::log_sync::relay::StreamHead as RelayStream;

pub(super) fn required(ctx: &Ctx<'_>, stream: &RelayStream, own: bool) -> bool {
    (own || !stream.is(&ctx.node_hex, &ctx.device_hex))
        && !stream.is(&ctx.owner_hex, &ctx.creation_device_hex)
        && !stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex)
}

pub(super) async fn pull_streams(
    ctx: &Ctx<'_>,
    streams: &[RelayStream],
    read: &Result<Applied, String>,
) -> Result<(bool, Vec<lastdb_api::owner_status::StatusPullStream>), String> {
    let required: Vec<_> = streams
        .iter()
        .filter(|stream| required(ctx, stream, false))
        .collect();
    let names: Vec<_> = required.iter().map(|stream| stream.row()).collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the pull observation heads could not be read: {error}"))?;
    let held = read.as_ref().ok().map(|applied| &applied.held);
    let facts = required
        .into_iter()
        .zip(heads)
        .map(
            |(stream, head)| crate::host::cloud_sync::types::PullStreamFacts {
                stream: stream.row(),
                relay_seq: stream.head_seq,
                relay_entry_id: stream.head_entry_id.clone(),
                local_seq: head.as_ref().map(|row| row.seq),
                local_entry_id: head.as_ref().map(|row| row.hash.clone()),
                paused: head.as_ref().is_some_and(|row| row.paused),
                held: held.is_some_and(|rows| rows.iter().any(|row| row.stream == stream.row())),
            },
        )
        .collect();
    Ok(crate::host::cloud_sync::types::pull_streams(
        facts,
        read.as_ref().is_ok_and(|applied| applied.listing_complete),
        read.is_err(),
    ))
}
