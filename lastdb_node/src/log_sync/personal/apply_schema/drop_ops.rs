//! Remote schema drops, fence-field reconciliation, and deterministic replay receipts.

use std::collections::BTreeSet;

use fold_db::fold_db_core::mutation_manager::{
    LogRow, ReplayStamp, ReplayStreamHead, SchemaReplayFieldWinners,
};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;
use sha2::{Digest, Sha256};

use super::super::apply::{failed, stamp_of};
use super::super::Ctx;
use super::recover::{
    collect_window_recovery, reconcile_with_recovery, LoweredWindowData, ReconcileOutcome,
};
use crate::log_sync::relay::RelayClient;

#[derive(PartialEq)]
struct DropReconcilePlan {
    pruned_target: Option<Schema>,
    lowered_window: Option<(Schema, ReplayStamp)>,
}

struct PreparedDropReconcile {
    plan: DropReconcilePlan,
    reconcile: ReconcileOutcome,
    window: Option<(ReplayStamp, LoweredWindowData)>,
}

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
    retained: Option<&LogRow>,
) -> Result<(), String> {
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
        .drop_replay_schema(name, &id, &digest, &stamp, &stamp)
        .await
        .map_err(fail)?;
    if dropped {
        return commit_drop_tx(ctx, stream, next, name, &stamp, None, retained)
            .await
            .map_err(fail);
    }
    for attempt in 0..2 {
        ctx.store
            .schema_manager()
            .ensure_unblocked(name)
            .await
            .map_err(fail)?;
        let plan = plan_surviving_drop(ctx, name, &stamp).await.map_err(fail)?;
        let _reconcile_guard = if plan.pruned_target.is_some() || plan.lowered_window.is_some() {
            Some(ctx.store.schema_manager().lock_schema_reconcile(name).await)
        } else {
            None
        };
        let reconcile = reconcile_with_recovery(
            ctx,
            client,
            (stream, header.seq),
            name,
            &stamp,
            plan.pruned_target.as_ref(),
        )
        .await?;
        let window = if let Some((ref target_schema, ref old_drop)) = plan.lowered_window {
            let win = collect_window_recovery(
                ctx,
                client,
                (stream, header.seq),
                target_schema,
                &stamp,
                old_drop,
            )
            .await?;
            Some((old_drop.clone(), win))
        } else {
            None
        };
        let prepared = PreparedDropReconcile {
            plan,
            reconcile,
            window,
        };
        match commit_drop_tx(ctx, stream, next, name, &stamp, Some(&prepared), retained).await {
            Ok(()) => return Ok(()),
            Err(SchemaError::Blocked(_)) if attempt == 0 => {}
            Err(error) => return Err(fail(error)),
        }
    }
    Err("a schema drop of another device conflicted repeatedly during replay".into())
}

async fn commit_drop_tx(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    name: &str,
    stamp: &ReplayStamp,
    prepared: Option<&PreparedDropReconcile>,
    retained: Option<&LogRow>,
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    manager
        .write_replay_at_head(stream, next, async {
            super::super::apply::stage_retained(ctx, retained).await?;
            manager
                .observe_replay_time(super::super::apply::observed_stamp_order(ctx, stamp))
                .await?;
            if let Some(prep) = prepared {
                let current = classify_surviving_drop_in_scope(ctx, name, stamp).await?;
                if current != prep.plan {
                    return Err(SchemaError::Blocked(
                        "schema changed during drop replay; retrying reconciliation".into(),
                    ));
                }
            }
            let prev_fence = manager.replay_schema_fence(name).await?;
            let stored_decls = manager.replay_schema_declarations(name).await?;
            let prev_epoch = manager.replay_schema_epoch(name).await?;
            let held_before = manager.replay_schema_winner(name).await?;
            let stored_schema = ctx.store.schema_manager().get_schema_metadata(name)?;
            let fields_before = match (
                stored_schema.as_ref(),
                manager.replay_schema_field_winners(name).await?,
            ) {
                (Some(schema), Some(fields)) => {
                    fields.validate_for_schema(schema)?;
                    fields
                }
                (Some(_), None) => {
                    return Err(SchemaError::InvalidData(
                        "missing schema field provenance row".into(),
                    ));
                }
                (None, Some(_)) => {
                    return Err(SchemaError::InvalidData(
                        "schema field provenance exists without a stored schema".into(),
                    ));
                }
                (None, None) => SchemaReplayFieldWinners::default(),
            };
            manager.accept_replay_schema_fence(name, stamp).await?;
            if prev_fence.is_some_and(|prev| &prev < stamp) {
                manager.lower_replay_drop_schema(name, stamp).await?;
            }
            manager.accept_replay_drop_schema(name, stamp).await?;
            manager.accept_replay_schema(name, stamp).await?;
            let next_decls = effective_declarations(
                &stored_decls,
                prev_epoch.as_ref(),
                &fields_before,
                held_before.as_ref(),
                stamp,
            );
            manager
                .stage_replay_schema_declarations(name, &next_decls, Some(stamp))
                .await?;
            reconcile_fenced_fields(ctx, name).await?;
            if prev_epoch.is_some_and(|epoch| &epoch <= stamp) {
                let next_epoch = next_decls.iter().next().cloned();
                manager
                    .stage_replay_schema_epoch(name, next_epoch.as_ref())
                    .await?;
            }
            if let Some(prep) = prepared {
                manager
                    .finish_deferred_replay_recovery(
                        name,
                        stamp,
                        &prep.reconcile.deferred,
                        &prep.reconcile.recovered,
                    )
                    .await?;
                if let Some((ref old_drop, ref win_rec)) = prep.window {
                    manager
                        .apply_lowered_window_recovery(
                            name,
                            (stamp, old_drop),
                            &win_rec.records,
                            &win_rec.snapshot_tombstones,
                            (
                                &win_rec.synthetic_tombstones,
                                &win_rec.live_synthetic_subslots,
                            ),
                        )
                        .await?;
                }
            }
            Ok(())
        })
        .await
        .map(|_| ())
}

async fn plan_surviving_drop(
    ctx: &Ctx<'_>,
    name: &str,
    stamp: &ReplayStamp,
) -> Result<DropReconcilePlan, SchemaError> {
    let _ = ctx.store.schema_manager().resolve_schema(name).await?;
    ctx.store
        .mutation_manager()
        .in_replay_read_scope(async { classify_surviving_drop_in_scope(ctx, name, stamp).await })
        .await
}

async fn classify_surviving_drop_in_scope(
    ctx: &Ctx<'_>,
    name: &str,
    stamp: &ReplayStamp,
) -> Result<DropReconcilePlan, SchemaError> {
    let Some(stored) = ctx.store.schema_manager().get_schema_metadata(name)? else {
        return Ok(DropReconcilePlan {
            pruned_target: None,
            lowered_window: None,
        });
    };
    let manager = ctx.store.mutation_manager();
    let prev_fence = manager.replay_schema_fence(name).await?;
    let old_drop = manager.replay_schema_drop_winner(name).await?;
    let fence = prev_fence
        .as_ref()
        .map_or_else(|| stamp.clone(), |prev| prev.clone().max(stamp.clone()));
    let held = manager.replay_schema_winner(name).await?;
    let stored_fields = manager
        .replay_schema_field_winners(name)
        .await?
        .ok_or_else(|| SchemaError::InvalidData("missing schema field provenance row".into()))?;
    stored_fields.validate_for_schema(&stored)?;
    let pruned_target =
        SchemaCore::prune_fenced_update(&stored, held.as_ref(), &stored_fields, &fence)?
            .map(|(pruned, _)| pruned);
    let lowered_window = if prev_fence.as_ref().is_some_and(|prev| prev < stamp)
        && old_drop.as_ref().is_some_and(|old| stamp < old)
    {
        let effective = pruned_target.clone().unwrap_or(stored);
        old_drop.map(|old| (effective, old))
    } else {
        None
    };
    Ok(DropReconcilePlan {
        pruned_target,
        lowered_window,
    })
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
    let stored_fields = manager
        .replay_schema_field_winners(name)
        .await?
        .ok_or_else(|| SchemaError::InvalidData("missing schema field provenance row".into()))?;
    stored_fields.validate_for_schema(&stored)?;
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
        time_ms: 0,
        signer: String::new(),
        stream: String::new(),
        seq: 0,
        extra: disk_format::dto_store::UnknownMembers::new(),
    }
}

pub(super) fn schema_receipt(
    domain: &[u8],
    header: &EntryHeader,
    next: &ReplayStreamHead,
) -> ([u8; 32], [u8; 32]) {
    let mut identity = Sha256::new();
    identity.update(domain);
    identity.update(header.signer.as_bytes());
    identity.update(header.stream.as_bytes());
    identity.update(header.seq.to_be_bytes());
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
