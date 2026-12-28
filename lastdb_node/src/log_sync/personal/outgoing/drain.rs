//! Send every queued spool batch for one database.

use super::{boundary, finish, next_batch};
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::{CallError, RelayClient, StreamHead as RelayStream};

pub(super) async fn drain(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), (CallError, Option<(u64, Option<u64>)>)> {
    if !ctx.runtime.captures_accepted() {
        return Err((
            CallError::text("local capture is off: the node must restart with a relay configured"),
            None,
        ));
    }
    let mut creation_known = streams
        .iter()
        .any(|stream| stream.is(&ctx.owner_hex, &ctx.creation_device_hex));
    let mut relay_head = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    while let Some(batch) = next_batch(ctx, streams)
        .await
        .map_err(|(e, first)| (e.into(), first))?
    {
        let first = batch
            .entries
            .first()
            .map(|entry| (entry.header().seq, Some(entry.header().time_ms)));
        let batch = boundary::resume_or_save(ctx, client, batch)
            .await
            .map_err(|err| (CallError::from(err), first))?;
        finish(ctx, client, &batch, &mut creation_known, &mut relay_head)
            .await
            .map_err(|err| (err, first))?;
    }
    Ok(())
}
