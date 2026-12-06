//! Apply remote schema puts and drops with author-clock and winner tracking.
//!
//! A schema has a winner row for its newest put or drop and a `drop-winner` row
//! for its newest drop, incompatible replacement, or post-drop recreation.
//! Every schema put or drop is ordered by `ReplayStamp`: compatible additive
//! evolutions preserve existing records, while incompatible definitions resolve
//! to the newest stamp and replace the losing schema's rows idempotently so no
//! conflict can stall the stream checkpoint.

mod drop_ops;
mod plan;

use fold_db::fold_db_core::mutation_manager::{ReplayStamp, ReplayStreamHead};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;

use super::apply::{failed, stamp_of, ApplyOutcome};
use super::body::SchemaChange;
use super::Ctx;
use drop_ops::{drop_schema, reconcile_fenced_fields, schema_receipt, zero_fence_stamp};
use plan::{classify_in_scope, plan_put, SchemaPlan};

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
        let mut reconciled: Option<(ReplayStamp, Option<Schema>)> = None;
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
            SchemaPlan::FenceLoser { floor, target, .. } => {
                ctx.store
                    .mutation_manager()
                    .reconcile_replay_schema_floor(&name, floor, target.as_deref())
                    .await
                    .map_err(fail)?;
                reconciled = Some((floor.clone(), target.as_deref().cloned()));
            }
            SchemaPlan::ReconcileLoad { schema, floor, .. } => {
                ctx.store
                    .mutation_manager()
                    .reconcile_replay_schema_floor(&name, floor, Some(schema.as_ref()))
                    .await
                    .map_err(fail)?;
                reconciled = Some((floor.clone(), Some(schema.as_ref().clone())));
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
                    reconciled.as_ref(),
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

async fn commit_put(
    ctx: &Ctx<'_>,
    name: &str,
    definition: Schema,
    stamp: &ReplayStamp,
    replace_receipt: (&[u8; 32], &[u8; 32]),
    reconciled: Option<&(ReplayStamp, Option<Schema>)>,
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
        SchemaPlan::FenceLoser {
            floor,
            loser,
            target,
        } => {
            if reconciled.is_none_or(|(f, t)| f != &floor || t.as_ref() != target.as_deref()) {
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
            if reconciled.is_none_or(|(f, t)| f != &floor || t.as_ref() != Some(schema.as_ref())) {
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
