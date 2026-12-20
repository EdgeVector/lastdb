//! First cuts precede ordinary outgoing sync. If missing-file notices
//! change the cut, preserve the findings and recheck that the relay is
//! still empty before using the first-snapshot recut operation.
use super::*;
use crate::log_sync::personal::{attachment_missing, attachment_repair};
use fold_db::storage::disk_pack::snapshot::LiveFileRef;

pub(super) fn references(
    cut: &DatabaseSnapshot,
    first: bool,
    named: bool,
) -> Result<Option<Vec<LiveFileRef>>, String> {
    if named || first {
        return cut.live_file_refs();
    }
    Ok(None)
}

pub(super) async fn publish(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    paused: Paused,
) -> Result<Report, String> {
    attachment_missing::announce_first(ctx, &paused.cut).await?;
    match publish_cut(ctx, client, paused, true).await {
        Ok((report, _)) => return Ok(report),
        Err(e) if e == attachment_repair::RECUT => {}
        Err(e) => return Err(e),
    }
    let streams = list_streams(ctx, client).await?.unwrap_or_default();
    require_empty_for_first(ctx, client, &streams).await?;
    if !super::super::cited::grant_book(&ctx.store)
        .await?
        .newest()
        .is_empty()
    {
        return Err("a shared first snapshot cannot discard pending entries".into());
    }
    ctx.store
        .db_ops()
        .recut_initial_snapshot()
        .await
        .map_err(|e| e.to_string())?;
    let next = pause(ctx, true, false)
        .await?
        .ok_or("missing preserved first snapshot")?;
    attachment_missing::announce_first(ctx, &next.cut).await?;
    Ok(publish_cut(ctx, client, next, true).await?.0)
}
