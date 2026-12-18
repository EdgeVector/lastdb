//! Planning and classification for incoming remote schema puts.

use std::collections::BTreeSet;

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, SchemaReplayFieldWinners};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;

use super::drop_ops::{effective_declarations, effective_epoch_floor, zero_fence_stamp};
use super::Ctx;

pub(super) enum SchemaPlan {
    NoOp,
    FenceLoser {
        floor: ReplayStamp,
        loser: ReplayStamp,
        decls: BTreeSet<ReplayStamp>,
        target: Option<Box<Schema>>,
    },
    ReconcileLoad {
        schema: Box<Schema>,
        field_winners: SchemaReplayFieldWinners,
        winner: ReplayStamp,
        floor: ReplayStamp,
        loser: ReplayStamp,
        decls: BTreeSet<ReplayStamp>,
        lowered_window: Option<(ReplayStamp, ReplayStamp)>,
    },
    Load {
        schema: Box<Schema>,
        field_winners: SchemaReplayFieldWinners,
        epoch: ReplayStamp,
        decls: BTreeSet<ReplayStamp>,
        fence_cutoff: Option<ReplayStamp>,
        lowered_window: Option<(ReplayStamp, ReplayStamp)>,
    },
    ReplaceIncompatible {
        loser: Option<ReplayStamp>,
    },
}

struct StoredMeta<'a> {
    held: Option<ReplayStamp>,
    winner: Option<ReplayStamp>,
    epoch: Option<ReplayStamp>,
    fence_held: Option<ReplayStamp>,
    drop_held: Option<ReplayStamp>,
    stored_decls: &'a BTreeSet<ReplayStamp>,
    decls: BTreeSet<ReplayStamp>,
    fields: &'a SchemaReplayFieldWinners,
}

pub(super) async fn plan_put(
    ctx: &Ctx<'_>,
    name: &str,
    definition: &Schema,
    stamp: &ReplayStamp,
    replace_receipt: (&[u8; 32], &[u8; 32]),
) -> Result<SchemaPlan, SchemaError> {
    let schema_manager = ctx.store.schema_manager();
    let _ = schema_manager.resolve_schema(name).await?;
    let replaced_here = schema_manager
        .replay_receipt_exists(replace_receipt.0, replace_receipt.1)
        .await?;
    ctx.store
        .mutation_manager()
        .in_replay_read_scope(async {
            classify_in_scope(ctx, name, definition, stamp, replaced_here).await
        })
        .await
}

pub(super) async fn classify_in_scope(
    ctx: &Ctx<'_>,
    name: &str,
    definition: &Schema,
    stamp: &ReplayStamp,
    replaced_here: bool,
) -> Result<SchemaPlan, SchemaError> {
    let manager = ctx.store.mutation_manager();
    let held = manager.replay_schema_winner(name).await?;
    let drop_held = manager.replay_schema_drop_winner(name).await?;
    let fence_held = manager.replay_schema_fence(name).await?;
    if drop_held.is_some() != fence_held.is_some() {
        return Err(SchemaError::InvalidData(
            "schema drop winner and schema fence rows are inconsistent".into(),
        ));
    }
    let beats_entry = |bound: &ReplayStamp| {
        if replaced_here {
            bound > stamp
        } else {
            bound >= stamp
        }
    };
    if fence_held.as_ref().is_some_and(beats_entry) {
        return Ok(SchemaPlan::NoOp);
    }
    if let Some(stored) = ctx.store.schema_manager().get_schema_metadata(name)? {
        let stored_fields = manager
            .replay_schema_field_winners(name)
            .await?
            .ok_or_else(|| {
                SchemaError::InvalidData("missing schema field provenance row".into())
            })?;
        let stored_epoch = manager.replay_schema_epoch(name).await?;
        let stored_decls = manager.replay_schema_declarations(name).await?;
        let zero = zero_fence_stamp();
        let fence_floor = fence_held.as_ref().unwrap_or(&zero);
        let decls = effective_declarations(
            &stored_decls,
            stored_epoch.as_ref(),
            &stored_fields,
            held.as_ref(),
            fence_floor,
        );
        let stored_winner = held.as_ref().filter(|bound| beats_entry(bound)).cloned();
        let meta = StoredMeta {
            held,
            winner: stored_winner,
            epoch: stored_epoch,
            fence_held,
            drop_held,
            stored_decls: &stored_decls,
            decls,
            fields: &stored_fields,
        };
        return plan_existing_schema(&stored, definition, meta, stamp);
    }
    if drop_held.as_ref().is_some_and(beats_entry) || held.as_ref().is_some_and(beats_entry) {
        return Ok(SchemaPlan::NoOp);
    }
    if manager.replay_schema_field_winners(name).await?.is_some() {
        return Err(SchemaError::InvalidData(
            "schema field provenance exists without a stored schema".into(),
        ));
    }
    let field_winners = SchemaCore::replay_field_winners_for(definition, stamp);
    let effective_fence = fence_held.clone();
    let lowered_window =
        compute_lowered_window(effective_fence.as_ref(), drop_held.as_ref(), stamp);
    let mut decls = BTreeSet::new();
    decls.insert(stamp.clone());
    Ok(SchemaPlan::Load {
        schema: Box::new(definition.clone()),
        field_winners,
        epoch: stamp.clone(),
        decls,
        fence_cutoff: effective_fence,
        lowered_window,
    })
}

fn plan_existing_schema(
    stored: &Schema,
    definition: &Schema,
    meta: StoredMeta<'_>,
    stamp: &ReplayStamp,
) -> Result<SchemaPlan, SchemaError> {
    let stored_wins = meta.winner.is_some();
    if let Some((merged, field_winners)) =
        SchemaCore::merge_replay_update(stored, definition, meta.held.as_ref(), meta.fields, stamp)?
    {
        let mut decls = meta.decls;
        decls.insert(stamp.clone());
        let epoch = decls
            .iter()
            .next()
            .cloned()
            .unwrap_or_else(|| stamp.clone());
        if stored_wins
            && merged == *stored
            && field_winners == *meta.fields
            && meta.epoch.as_ref() == Some(&epoch)
            && meta.stored_decls.contains(stamp)
        {
            return Ok(SchemaPlan::NoOp);
        }
        let lowered_window =
            compute_lowered_window(meta.fence_held.as_ref(), meta.drop_held.as_ref(), &epoch);
        return Ok(SchemaPlan::Load {
            schema: Box::new(merged),
            field_winners,
            epoch,
            decls,
            fence_cutoff: meta.fence_held,
            lowered_window,
        });
    }
    if let Some((merged, field_winners, loser)) = SchemaCore::resolve_fenced_merge(
        stored,
        definition,
        meta.held.as_ref(),
        meta.fields,
        stamp,
    )? {
        let new_fence = match meta.fence_held.as_ref() {
            Some(prev) => prev.clone().max(loser),
            None => loser,
        };
        let mut decls: BTreeSet<ReplayStamp> = meta
            .decls
            .into_iter()
            .filter(|held_decl| held_decl > &new_fence)
            .collect();
        if stamp > &new_fence {
            decls.insert(stamp.clone());
        }
        let winner = meta.winner.unwrap_or_else(|| stamp.clone());
        let floor = effective_epoch_floor(&decls, &winner, &new_fence);
        let lowered_window =
            compute_lowered_window(Some(&new_fence), meta.drop_held.as_ref(), &floor);
        return Ok(SchemaPlan::ReconcileLoad {
            schema: Box::new(merged),
            field_winners,
            winner,
            floor,
            loser: new_fence,
            decls,
            lowered_window,
        });
    }
    if let Some(winner) = meta.winner {
        let new_fence = meta
            .fence_held
            .as_ref()
            .map_or_else(|| stamp.clone(), |prev| prev.clone().max(stamp.clone()));
        let decls: BTreeSet<ReplayStamp> = meta
            .decls
            .into_iter()
            .filter(|held_decl| held_decl > &new_fence)
            .collect();
        let floor = effective_epoch_floor(&decls, &winner, &new_fence);
        let target =
            SchemaCore::prune_fenced_update(stored, meta.held.as_ref(), meta.fields, &new_fence)?
                .map(|(pruned, _)| Box::new(pruned));
        return Ok(SchemaPlan::FenceLoser {
            floor,
            loser: new_fence,
            decls,
            target,
        });
    }
    Ok(SchemaPlan::ReplaceIncompatible { loser: meta.held })
}

fn compute_lowered_window(
    fence: Option<&ReplayStamp>,
    old_drop: Option<&ReplayStamp>,
    epoch_or_floor: &ReplayStamp,
) -> Option<(ReplayStamp, ReplayStamp)> {
    let (fence, old_drop) = fence.zip(old_drop)?;
    let new_drop = fence.clone().max(epoch_or_floor.clone());
    (new_drop < *old_drop).then(|| (new_drop, old_drop.clone()))
}
