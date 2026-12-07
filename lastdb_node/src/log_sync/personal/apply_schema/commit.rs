//! Atomic in-transaction commit for planned remote schema puts.

use std::collections::BTreeSet;

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, SchemaReplayFieldWinners};
use fold_db::schema::types::{Schema, SchemaError};

use super::super::Ctx;
use super::drop_ops::reconcile_fenced_fields;
use super::plan::{classify_in_scope, SchemaPlan};
use super::recover::LoweredWindowData;
use super::PreparedReconcile;

type WindowMatch<'a> = Option<(&'a ReplayStamp, &'a ReplayStamp, &'a LoweredWindowData)>;

pub(super) async fn commit_put(
    ctx: &Ctx<'_>,
    name: &str,
    definition: Schema,
    stamp: &ReplayStamp,
    replace_receipt: (&[u8; 32], &[u8; 32]),
    reconciled: Option<&PreparedReconcile>,
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    manager
        .observe_replay_time(super::super::apply::observed_stamp_order(ctx, stamp))
        .await?;
    let replaced_here = ctx
        .store
        .schema_manager()
        .replay_receipt_exists(replace_receipt.0, replace_receipt.1)
        .await?;
    match classify_in_scope(ctx, name, &definition, stamp, replaced_here).await? {
        SchemaPlan::NoOp => Ok(()),
        SchemaPlan::FenceLoser {
            floor,
            loser,
            decls,
            target,
        } => {
            commit_fence_loser(
                ctx,
                name,
                (&floor, &loser, &decls),
                target.as_deref(),
                reconciled,
            )
            .await
        }
        SchemaPlan::ReconcileLoad {
            schema,
            field_winners,
            winner,
            floor,
            loser,
            decls,
            lowered_window,
        } => {
            let window_rec = match_window_plan(reconciled, lowered_window.as_ref(), &schema)?;
            commit_reconcile_load(
                ctx,
                name,
                ReconcileLoadCommit {
                    schema: *schema,
                    field_winners: &field_winners,
                    winner: &winner,
                    floor: &floor,
                    loser: &loser,
                    decls: &decls,
                    window_rec,
                },
                reconciled,
            )
            .await
        }
        SchemaPlan::Load {
            schema,
            field_winners,
            epoch,
            decls,
            preserve_fence,
            fence_cutoff,
            lowered_window,
        } => {
            let window_rec = match_window_plan(reconciled, lowered_window.as_ref(), &schema)?;
            commit_load(
                ctx,
                name,
                stamp,
                LoadCommit {
                    schema: *schema,
                    field_winners: &field_winners,
                    epoch: &epoch,
                    decls: &decls,
                    preserve_fence: preserve_fence.as_ref(),
                    fence_cutoff: fence_cutoff.as_ref(),
                    window_rec,
                },
            )
            .await
        }
        SchemaPlan::ReplaceIncompatible { .. } => Err(SchemaError::Blocked(
            "schema changed incompatibly during replay; retrying replacement".into(),
        )),
    }
}

async fn commit_fence_loser(
    ctx: &Ctx<'_>,
    name: &str,
    (floor, loser, decls): (&ReplayStamp, &ReplayStamp, &BTreeSet<ReplayStamp>),
    target: Option<&Schema>,
    reconciled: Option<&PreparedReconcile>,
) -> Result<(), SchemaError> {
    let Some((_, _, rec)) = reconciled
        .and_then(|p| p.floor_plan.as_ref())
        .filter(|(f, t, _)| f == floor && t.as_ref() == target)
    else {
        return Err(SchemaError::Blocked(
            "schema winner changed during replay; retrying floor reconciliation".into(),
        ));
    };
    let manager = ctx.store.mutation_manager();
    manager.accept_replay_schema_fence(name, loser).await?;
    manager.accept_replay_drop_schema(name, floor).await?;
    manager.stage_replay_schema_epoch(name, Some(floor)).await?;
    manager
        .stage_replay_schema_declarations(name, decls, Some(loser))
        .await?;
    reconcile_fenced_fields(ctx, name).await?;
    manager
        .finish_deferred_replay_recovery(name, floor, &rec.deferred, &rec.recovered)
        .await
}

struct ReconcileLoadCommit<'a> {
    schema: Schema,
    field_winners: &'a SchemaReplayFieldWinners,
    winner: &'a ReplayStamp,
    floor: &'a ReplayStamp,
    loser: &'a ReplayStamp,
    decls: &'a BTreeSet<ReplayStamp>,
    window_rec: WindowMatch<'a>,
}

async fn commit_reconcile_load(
    ctx: &Ctx<'_>,
    name: &str,
    item: ReconcileLoadCommit<'_>,
    reconciled: Option<&PreparedReconcile>,
) -> Result<(), SchemaError> {
    let Some((_, _, rec)) = reconciled
        .and_then(|p| p.floor_plan.as_ref())
        .filter(|(f, t, _)| f == item.floor && t.as_ref() == Some(&item.schema))
    else {
        return Err(SchemaError::Blocked(
            "schema winner changed during replay; retrying floor reconciliation".into(),
        ));
    };
    let manager = ctx.store.mutation_manager();
    manager.accept_replay_schema_fence(name, item.loser).await?;
    manager.accept_replay_drop_schema(name, item.floor).await?;
    manager.lower_replay_drop_schema(name, item.floor).await?;
    ctx.store
        .schema_manager()
        .replace_reconciled_schema(item.schema)
        .await?;
    manager.accept_replay_schema(name, item.winner).await?;
    manager
        .stage_replay_schema_field_winners(name, item.field_winners)
        .await?;
    manager
        .stage_replay_schema_epoch(name, Some(item.floor))
        .await?;
    manager
        .stage_replay_schema_declarations(name, item.decls, Some(item.loser))
        .await?;
    manager
        .finish_deferred_replay_recovery(name, item.floor, &rec.deferred, &rec.recovered)
        .await?;
    if let Some((new_drop, old_drop, win_rec)) = item.window_rec {
        apply_window(manager, name, new_drop, old_drop, win_rec).await?;
    }
    Ok(())
}

async fn apply_window(
    manager: &fold_db::fold_db_core::mutation_manager::MutationManager,
    name: &str,
    new_drop: &ReplayStamp,
    old_drop: &ReplayStamp,
    win_rec: &LoweredWindowData,
) -> Result<(), SchemaError> {
    manager
        .apply_lowered_window_recovery(
            name,
            (new_drop, old_drop),
            &win_rec.records,
            &win_rec.snapshot_tombstones,
            (
                &win_rec.synthetic_tombstones,
                &win_rec.live_synthetic_subslots,
            ),
        )
        .await
}

fn match_window_plan<'a>(
    reconciled: Option<&'a PreparedReconcile>,
    expected: Option<&(ReplayStamp, ReplayStamp)>,
    schema: &Schema,
) -> Result<WindowMatch<'a>, SchemaError> {
    let Some((exp_new, exp_old)) = expected else {
        return Ok(None);
    };
    let Some((new_drop, old_drop, _, win_rec)) = reconciled
        .and_then(|p| p.window_plan.as_ref())
        .filter(|(n, o, s, _)| n == exp_new && o == exp_old && s == schema)
    else {
        return Err(SchemaError::Blocked(
            "schema lowered window changed during replay; retrying recovery".into(),
        ));
    };
    Ok(Some((new_drop, old_drop, win_rec)))
}

struct LoadCommit<'a> {
    schema: Schema,
    field_winners: &'a SchemaReplayFieldWinners,
    epoch: &'a ReplayStamp,
    decls: &'a BTreeSet<ReplayStamp>,
    preserve_fence: Option<&'a ReplayStamp>,
    fence_cutoff: Option<&'a ReplayStamp>,
    window_rec: WindowMatch<'a>,
}

async fn commit_load(
    ctx: &Ctx<'_>,
    name: &str,
    stamp: &ReplayStamp,
    load: LoadCommit<'_>,
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    ctx.store
        .schema_manager()
        .load_schema_internal(load.schema)
        .await?;
    manager.accept_replay_schema(name, stamp).await?;
    manager
        .stage_replay_schema_field_winners(name, load.field_winners)
        .await?;
    manager
        .stage_replay_schema_epoch(name, Some(load.epoch))
        .await?;
    manager
        .stage_replay_schema_declarations(name, load.decls, load.fence_cutoff)
        .await?;
    if let Some(fence) = load.preserve_fence {
        manager.accept_replay_schema_fence(name, fence).await?;
    }
    manager.lower_replay_drop_schema(name, load.epoch).await?;
    if let Some((new_drop, old_drop, win_rec)) = load.window_rec {
        apply_window(manager, name, new_drop, old_drop, win_rec).await?;
    }
    Ok(())
}
