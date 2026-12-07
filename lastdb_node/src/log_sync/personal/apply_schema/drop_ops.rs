//! Remote schema drops, fence-field reconciliation, and deterministic replay receipts.

use std::collections::BTreeSet;

use fold_db::fold_db_core::mutation_manager::{
    ReplayStamp, ReplayStreamHead, SchemaReplayFieldWinners,
};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;
use sha2::{Digest, Sha256};

use super::super::apply::{failed, stamp_of};
use super::super::Ctx;
use super::recover::reconcile_with_recovery;
use crate::log_sync::relay::RelayClient;

/// A schema drop is a paged removal in several transactions, so the head row
/// cannot join it. The removal keeps a receipt that makes it run once, and the
/// head row follows it. A crash between the two repeats the removal as a no-op.
pub(super) async fn drop_schema(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    name: &str,
) -> Result<(), String> {
    let manager = ctx.store.mutation_manager();
    let stamp = stamp_of(header);
    let (id, digest) = schema_receipt(disk_format::crypto::REPLAY_SCHEMA_DROP_DOMAIN, header, next);
    let fail = |error: SchemaError| {
        failed(
            "a schema drop of another device could not be applied",
            &error,
        )
    };
    let dropped = ctx
        .store
        .schema_manager()
        .drop_replay_schema(name, &id, &digest, &stamp, Some(&stamp))
        .await
        .map_err(fail)?;
    let (_reconcile_guard, reconcile) = if dropped {
        (None, None)
    } else {
        let target = planned_fenced_target(ctx, name, &stamp)
            .await
            .map_err(fail)?;
        let guard = if target.is_some() {
            Some(ctx.store.schema_manager().lock_schema_reconcile(name).await)
        } else {
            None
        };
        let outcome = reconcile_with_recovery(
            ctx,
            client,
            (stream, header.writer_seq),
            name,
            &stamp,
            target.as_ref(),
        )
        .await?;
        (guard, Some(outcome))
    };
    manager
        .write_replay_at_head(stream, next, async {
            manager
                .observe_replay_time(super::super::apply::observed_stamp_order(ctx, &stamp))
                .await?;
            let prev_fence = manager.replay_schema_fence(name).await?;
            let stored_decls = manager.replay_schema_declarations(name).await?;
            let prev_epoch = manager.replay_schema_epoch(name).await?;
            let held_before = manager.replay_schema_winner(name).await?;
            let fields_before = manager.replay_schema_field_winners(name).await?;
            manager.accept_replay_schema_fence(name, &stamp).await?;
            if prev_fence.is_some_and(|prev| prev < stamp) {
                manager.lower_replay_drop_schema(name, &stamp).await?;
            }
            manager.accept_replay_drop_schema(name, &stamp).await?;
            manager.accept_replay_schema(name, &stamp).await?;
            let next_decls = effective_declarations(
                &stored_decls,
                prev_epoch.as_ref(),
                &fields_before,
                held_before.as_ref(),
                &stamp,
            );
            manager
                .stage_replay_schema_declarations(name, &next_decls, Some(&stamp))
                .await?;
            reconcile_fenced_fields(ctx, name).await?;
            if prev_epoch.is_some_and(|epoch| epoch <= stamp) {
                let next_epoch = next_decls.iter().next().cloned();
                manager
                    .stage_replay_schema_epoch(name, next_epoch.as_ref())
                    .await?;
            }
            if let Some(rec) = &reconcile {
                manager
                    .finish_deferred_replay_recovery(name, &stamp, &rec.deferred, &rec.recovered)
                    .await?;
            }
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(fail)
}

async fn planned_fenced_target(
    ctx: &Ctx<'_>,
    name: &str,
    stamp: &ReplayStamp,
) -> Result<Option<Schema>, SchemaError> {
    let schema_manager = ctx.store.schema_manager();
    let _ = schema_manager.resolve_schema(name).await?;
    let manager = ctx.store.mutation_manager();
    manager
        .in_replay_read_scope(async {
            let Some(stored) = schema_manager.get_schema_metadata(name)? else {
                return Ok(None);
            };
            let prev_fence = manager.replay_schema_fence(name).await?;
            let fence = prev_fence.map_or_else(|| stamp.clone(), |prev| prev.max(stamp.clone()));
            let held = manager.replay_schema_winner(name).await?;
            let stored_fields = manager.replay_schema_field_winners(name).await?;
            Ok(
                SchemaCore::prune_fenced_update(&stored, held.as_ref(), &stored_fields, &fence)?
                    .map(|(pruned, _)| pruned),
            )
        })
        .await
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

pub(super) fn effective_declarations(
    stored_decls: &BTreeSet<ReplayStamp>,
    stored_epoch: Option<&ReplayStamp>,
    fields: &SchemaReplayFieldWinners,
    held: Option<&ReplayStamp>,
    fence_floor: &ReplayStamp,
) -> BTreeSet<ReplayStamp> {
    let mut decls = fields.stamps_above(fence_floor);
    decls.extend(
        stored_decls
            .iter()
            .filter(|stamp| *stamp > fence_floor)
            .cloned(),
    );
    if let Some(epoch) = stored_epoch.filter(|stamp| *stamp > fence_floor) {
        decls.insert(epoch.clone());
    }
    if let Some(winner) = held.filter(|stamp| *stamp > fence_floor) {
        decls.insert(winner.clone());
    }
    decls
}

pub(super) fn effective_epoch_floor(
    declarations: &BTreeSet<ReplayStamp>,
    winner: &ReplayStamp,
    fence: &ReplayStamp,
) -> ReplayStamp {
    declarations
        .iter()
        .find(|stamp| *stamp > fence)
        .cloned()
        .unwrap_or_else(|| winner.clone())
}
