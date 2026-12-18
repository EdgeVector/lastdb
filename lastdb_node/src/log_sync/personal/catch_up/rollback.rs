//! Protect the already-applied positions before switching stores.

use super::super::{snapshot_known, snapshot_restore::SnapshotBase, Ctx};

/// The start of the refusal of a snapshot that would move a database back.
const ROLLBACK: &str = "the snapshot would move this database back";

/// The rollback check of a restore: a snapshot never moves a database back. It is refused when
/// its snapshot sequence is below the one this device already installed or published (the
/// `snapshot-known.json` record of the same relay), or when it holds any stream other than the
/// creation stream and this device's own behind the head row this store applied. The own stream is
/// kept apart (`keep`) and its check follows. A device with no store and no record (a fresh
/// device) has nothing to compare: the check passes.
pub(super) async fn refuse_rollback(ctx: &Ctx<'_>, base: &SnapshotBase) -> Result<(), String> {
    let origin = snapshot_known::origin(&base.relay);
    let floor = snapshot_known::known_checked(&ctx.host.home, &ctx.database_id)?
        .filter(|status| status.relay.as_deref() == Some(origin.as_str()))
        .and_then(|status| status.seq)
        .unwrap_or(0);
    // A proof build stands in for a device that holds a newer snapshot than the relay serves.
    #[cfg(feature = "proof-future-label")]
    let floor = floor.max(crate::log_sync::proof_future::known_snapshot(
        ctx.host,
        &ctx.database_id,
    ));
    if base.seq < floor {
        return Err(format!(
            "{ROLLBACK}: the relay's newest snapshot is {}, and this device already holds \
             snapshot {floor}",
            base.seq
        ));
    }
    let heads = ctx
        .runtime
        .stream_head_rows()
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let creation = format!("{}:{}", ctx.owner_hex, ctx.creation_device_hex);
    for (stream, head) in &heads {
        if head.seq == 0 || *stream == creation || *stream == ctx.own_stream {
            continue;
        }
        let held = base.through_of(stream).unwrap_or(0);
        if held < head.seq {
            return Err(format!(
                "{ROLLBACK}: the snapshot holds stream {stream} through {held}, and this store \
                 applied it through {}",
                head.seq
            ));
        }
    }
    Ok(())
}
