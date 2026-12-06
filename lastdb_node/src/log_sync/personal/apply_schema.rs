//! Apply remote schema puts and drops with author-clock and winner tracking.
//!
//! A schema has a winner row for its newest put or drop and a `drop-winner` row
//! for its newest drop, incompatible replacement, or post-drop recreation.
//! Every schema put or drop is ordered by `ReplayStamp`: compatible additive
//! evolutions preserve existing records, while incompatible definitions resolve
//! to the newest stamp and replace the losing schema's rows idempotently so no
//! conflict can stall the stream checkpoint.

mod drop_ops;

use fold_db::fold_db_core::mutation_manager::{
    ReplayStamp, ReplayStreamHead, SchemaReplayFieldWinners,
};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;

use super::apply::{failed, stamp_of, ApplyOutcome};
use super::body::SchemaChange;
use super::Ctx;
use drop_ops::{
    drop_schema, effective_epoch_floor, reconcile_fenced_fields, schema_receipt, zero_fence_stamp,
};

enum SchemaPlan {
    NoOp,
    FenceLoser {
        floor: ReplayStamp,
        loser: ReplayStamp,
    },
    ReconcileLoad {
        schema: Box<Schema>,
        field_winners: SchemaReplayFieldWinners,
        winner: ReplayStamp,
        floor: ReplayStamp,
        loser: ReplayStamp,
    },
    Load {
        schema: Box<Schema>,
        field_winners: SchemaReplayFieldWinners,
        epoch: ReplayStamp,
        preserve_fence: Option<ReplayStamp>,
    },
    ReplaceIncompatible {
        loser: Option<ReplayStamp>,
    },
}

#[inline(never)]
pub(super) fn remote_schema<'a>(
    ctx: &'a Ctx<'_>,
    stream: &'a str,
    next: &'a ReplayStreamHead,
    header: &'a EntryHeader,
    schema: SchemaChange,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ApplyOutcome, String>> + Send + 'a>>
{
    Box::pin(remote_schema_inner(ctx, stream, next, header, schema))
}

async fn remote_schema_inner(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    schema: SchemaChange,
) -> Result<ApplyOutcome, String> {
    let mgr = ctx.store.schema_manager();
    let _write_guard = mgr.lock_schema_writes().await;
    mgr.ensure_unblocked(&schema.name)
        .await
        .map_err(|error| failed("a schema of another device could not be applied", &error))?;
    if let Some(definition) = schema.definition {
        put_schema(ctx, stream, next, header, definition).await
    } else {
        drop_schema(ctx, stream, next, header, &schema.name)
            .await
            .map(|()| ApplyOutcome::Applied)
    }
}

async fn put_schema(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    mut definition: Schema,
) -> Result<ApplyOutcome, String> {
    if SchemaCore::prepare_replay_schema(&mut definition).is_err() {
        return Ok(ApplyOutcome::InvalidEntry(
            "a schema entry is not a valid owned schema",
        ));
    }
    let stamp = stamp_of(header);
    let name = definition.name.clone();
    let (replace_id, replace_digest) = schema_receipt(
        disk_format::crypto::REPLAY_SCHEMA_REPLACE_DOMAIN,
        header,
        next,
    );
    let fail =
        |error: SchemaError| failed("a schema of another device could not be applied", &error);
    for attempt in 0..2 {
        ctx.store
            .schema_manager()
            .ensure_unblocked(&name)
            .await
            .map_err(fail)?;
        let plan = plan_put(
            ctx,
            &name,
            &definition,
            &stamp,
            (&replace_id, &replace_digest),
        )
        .await
        .map_err(fail)?;
        let mut reconciled_floor: Option<ReplayStamp> = None;
        match &plan {
            SchemaPlan::ReplaceIncompatible { loser } => {
                let fence = loser.clone().unwrap_or_else(zero_fence_stamp);
                let _ = ctx
                    .store
                    .schema_manager()
                    .drop_replay_schema(&name, &replace_id, &replace_digest, &stamp, Some(&fence))
                    .await
                    .map_err(fail)?;
            }
            SchemaPlan::FenceLoser { floor, .. } | SchemaPlan::ReconcileLoad { floor, .. } => {
                ctx.store
                    .mutation_manager()
                    .reconcile_replay_schema_floor(&name, floor)
                    .await
                    .map_err(fail)?;
                reconciled_floor = Some(floor.clone());
            }
            SchemaPlan::NoOp | SchemaPlan::Load { .. } => {}
        }
        let outcome = ctx
            .store
            .mutation_manager()
            .write_replay_at_head(
                stream,
                next,
                commit_put(
                    ctx,
                    &name,
                    definition.clone(),
                    &stamp,
                    (&replace_id, &replace_digest),
                    reconciled_floor.as_ref(),
                ),
            )
            .await;
        match outcome {
            Ok(_) => return Ok(ApplyOutcome::Applied),
            Err(SchemaError::Blocked(_)) if attempt == 0 => {}
            Err(error) => return Err(fail(error)),
        }
    }
    Err("a schema of another device changed concurrently during replay".into())
}

async fn plan_put(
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

async fn classify_in_scope(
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
    let beats_entry = |bound: &ReplayStamp| {
        if replaced_here {
            bound > stamp
        } else {
            bound >= stamp
        }
    };
    // Homes created before `schema-fence` existed carry only `drop-winner`; fall
    // back to it so pre-drop declarations never merge into a recreated schema.
    if fence_held
        .as_ref()
        .or(drop_held.as_ref())
        .is_some_and(beats_entry)
    {
        return Ok(SchemaPlan::NoOp);
    }
    if let Some(stored) = ctx.store.schema_manager().get_schema_metadata(name)? {
        let stored_fields = manager.replay_schema_field_winners(name).await?;
        let stored_epoch = manager.replay_schema_epoch(name).await?;
        let stored_winner = held.as_ref().filter(|bound| beats_entry(bound)).cloned();
        let meta = StoredMeta {
            held,
            winner: stored_winner,
            epoch: stored_epoch,
            fields: &stored_fields,
        };
        return plan_existing_schema(&stored, definition, meta, stamp);
    }
    if drop_held.as_ref().is_some_and(beats_entry) || held.as_ref().is_some_and(beats_entry) {
        return Ok(SchemaPlan::NoOp);
    }
    let field_winners = SchemaCore::replay_field_winners_for(definition, stamp);
    let preserve_fence = if fence_held.is_none() {
        drop_held
    } else {
        None
    };
    Ok(SchemaPlan::Load {
        schema: Box::new(definition.clone()),
        field_winners,
        epoch: stamp.clone(),
        preserve_fence,
    })
}

struct StoredMeta<'a> {
    held: Option<ReplayStamp>,
    winner: Option<ReplayStamp>,
    epoch: Option<ReplayStamp>,
    fields: &'a SchemaReplayFieldWinners,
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
        let base_epoch = meta.epoch.as_ref().or(meta.held.as_ref());
        let epoch = base_epoch.map_or_else(|| stamp.clone(), |e| e.min(stamp).clone());
        return Ok(
            if stored_wins
                && merged == *stored
                && field_winners == *meta.fields
                && meta.epoch.as_ref() == Some(&epoch)
            {
                SchemaPlan::NoOp
            } else {
                SchemaPlan::Load {
                    schema: Box::new(merged),
                    field_winners,
                    epoch,
                    preserve_fence: None,
                }
            },
        );
    }
    if let Some((merged, field_winners, loser)) = SchemaCore::resolve_fenced_merge(
        stored,
        definition,
        meta.held.as_ref(),
        meta.fields,
        stamp,
    )? {
        let winner = meta.winner.unwrap_or_else(|| stamp.clone());
        let mut floor = effective_epoch_floor(meta.epoch.as_ref(), &field_winners, &winner, &loser);
        if stamp > &loser {
            floor = floor.min(stamp.clone());
        }
        return Ok(SchemaPlan::ReconcileLoad {
            schema: Box::new(merged),
            field_winners,
            winner,
            floor,
            loser,
        });
    }
    if let Some(winner) = meta.winner {
        let floor = effective_epoch_floor(meta.epoch.as_ref(), meta.fields, &winner, stamp);
        return Ok(SchemaPlan::FenceLoser {
            floor,
            loser: stamp.clone(),
        });
    }
    Ok(SchemaPlan::ReplaceIncompatible { loser: meta.held })
}

async fn commit_put(
    ctx: &Ctx<'_>,
    name: &str,
    definition: Schema,
    stamp: &ReplayStamp,
    replace_receipt: (&[u8; 32], &[u8; 32]),
    reconciled_floor: Option<&ReplayStamp>,
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    manager
        .observe_replay_time(super::apply::observed_stamp_order(ctx, stamp))
        .await?;
    let replaced_here = ctx
        .store
        .schema_manager()
        .replay_receipt_exists(replace_receipt.0, replace_receipt.1)
        .await?;
    match classify_in_scope(ctx, name, &definition, stamp, replaced_here).await? {
        SchemaPlan::NoOp => Ok(()),
        SchemaPlan::FenceLoser { floor, loser } => {
            if reconciled_floor != Some(&floor) {
                return Err(SchemaError::Blocked(
                    "schema winner changed during replay; retrying floor reconciliation".into(),
                ));
            }
            manager.accept_replay_schema_fence(name, &loser).await?;
            manager.accept_replay_drop_schema(name, &floor).await?;
            manager
                .stage_replay_schema_epoch(name, Some(&floor))
                .await?;
            reconcile_fenced_fields(ctx, name).await?;
            Ok(())
        }
        SchemaPlan::ReconcileLoad {
            schema,
            field_winners,
            winner,
            floor,
            loser,
        } => {
            if reconciled_floor != Some(&floor) {
                return Err(SchemaError::Blocked(
                    "schema winner changed during replay; retrying floor reconciliation".into(),
                ));
            }
            manager.accept_replay_schema_fence(name, &loser).await?;
            manager.accept_replay_drop_schema(name, &floor).await?;
            manager.lower_replay_drop_schema(name, &floor).await?;
            ctx.store
                .schema_manager()
                .replace_reconciled_schema(*schema)
                .await?;
            manager.accept_replay_schema(name, &winner).await?;
            manager
                .stage_replay_schema_field_winners(name, &field_winners)
                .await?;
            manager
                .stage_replay_schema_epoch(name, Some(&floor))
                .await?;
            Ok(())
        }
        SchemaPlan::Load {
            schema,
            field_winners,
            epoch,
            preserve_fence,
        } => {
            ctx.store
                .schema_manager()
                .load_schema_internal(*schema)
                .await?;
            manager.accept_replay_schema(name, stamp).await?;
            manager
                .stage_replay_schema_field_winners(name, &field_winners)
                .await?;
            manager
                .stage_replay_schema_epoch(name, Some(&epoch))
                .await?;
            manager.lower_replay_drop_schema(name, &epoch).await?;
            if let Some(fence) = preserve_fence {
                manager.accept_replay_schema_fence(name, &fence).await?;
            }
            Ok(())
        }
        SchemaPlan::ReplaceIncompatible { .. } => Err(SchemaError::Blocked(
            "schema changed incompatibly during replay; retrying replacement".into(),
        )),
    }
}
