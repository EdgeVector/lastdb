//! Remote schema drops, fence-field reconciliation, and deterministic replay receipts.

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, ReplayStreamHead};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;
use sha2::{Digest, Sha256};

use super::super::apply::{failed, stamp_of};
use super::super::Ctx;

/// A schema drop is a paged removal in several transactions, so the head row
/// cannot join it. The removal keeps a receipt that makes it run once, and the
/// head row follows it. A crash between the two repeats the removal as a no-op.
pub(super) async fn drop_schema(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    name: &str,
) -> Result<(), String> {
    let manager = ctx.store.mutation_manager();
    let stamp = stamp_of(header);
    let (id, digest) = schema_receipt(disk_format::crypto::REPLAY_SCHEMA_DROP_DOMAIN, header, next);
    let done = async {
        let dropped = ctx
            .store
            .schema_manager()
            .drop_replay_schema(name, &id, &digest, &stamp, Some(&stamp))
            .await?;
        if !dropped {
            let target = manager
                .in_replay_read_scope(fenced_target_for_drop(ctx, name, &stamp))
                .await?;
            manager
                .reconcile_replay_schema_floor(name, &stamp, target.as_ref())
                .await?;
        }
        manager
            .write_replay_at_head(stream, next, async {
                manager
                    .observe_replay_time(super::super::apply::observed_stamp_order(ctx, &stamp))
                    .await?;
                manager.accept_replay_schema_fence(name, &stamp).await?;
                manager.accept_replay_drop_schema(name, &stamp).await?;
                manager.accept_replay_schema(name, &stamp).await?;
                reconcile_fenced_fields(ctx, name).await?;
                Ok(())
            })
            .await
            .map(|_| ())
    };
    done.await.map_err(|error| {
        failed(
            "a schema drop of another device could not be applied",
            &error,
        )
    })
}

async fn fenced_target_for_drop(
    ctx: &Ctx<'_>,
    name: &str,
    stamp: &ReplayStamp,
) -> Result<Option<Schema>, SchemaError> {
    let Some(stored) = ctx.store.schema_manager().resolve_schema(name).await? else {
        return Ok(None);
    };
    let manager = ctx.store.mutation_manager();
    let held = manager.replay_schema_winner(name).await?;
    let stored_fields = manager.replay_schema_field_winners(name).await?;
    Ok(
        SchemaCore::prune_fenced_update(&stored, held.as_ref(), &stored_fields, stamp)?
            .map_or(Some(stored), |(pruned, _)| Some(pruned)),
    )
}

pub(super) async fn reconcile_fenced_fields(ctx: &Ctx<'_>, name: &str) -> Result<(), SchemaError> {
    let Some(stored) = ctx.store.schema_manager().resolve_schema(name).await? else {
        return Ok(());
    };
    let manager = ctx.store.mutation_manager();
    let Some(fence) = manager.replay_schema_fence(name).await? else {
        return Ok(());
    };
    let held = manager.replay_schema_winner(name).await?;
    let stored_fields = manager.replay_schema_field_winners(name).await?;
    let Some((pruned, next_winners)) =
        SchemaCore::prune_fenced_update(&stored, held.as_ref(), &stored_fields, &fence)?
    else {
        return Ok(());
    };
    ctx.store
        .schema_manager()
        .replace_reconciled_schema(pruned)
        .await?;
    manager
        .stage_replay_schema_field_winners(name, &next_winners)
        .await
}

pub(super) fn zero_fence_stamp() -> ReplayStamp {
    ReplayStamp {
        ordering_ms: 0,
        writer_key: String::new(),
        writer_device: String::new(),
        writer_seq: 0,
    }
}

pub(super) fn schema_receipt(
    domain: &[u8],
    header: &EntryHeader,
    next: &ReplayStreamHead,
) -> ([u8; 32], [u8; 32]) {
    let mut identity = Sha256::new();
    identity.update(domain);
    identity.update(header.node_key.as_bytes());
    identity.update(header.device_id.as_bytes());
    identity.update(header.writer_seq.to_be_bytes());
    let digest = Sha256::digest(next.hash.as_bytes());
    (identity.finalize().into(), digest.into())
}
