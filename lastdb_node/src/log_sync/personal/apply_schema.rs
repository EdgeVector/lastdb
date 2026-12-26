//! Apply remote schema puts and drops with author-clock and winner tracking.
//!
//! A schema has a winner row for its newest put or drop and a `drop-winner` row
//! for its newest drop, incompatible replacement, or post-drop recreation.
//! Every schema put or drop is ordered by `ReplayStamp`: compatible additive
//! evolutions preserve existing records, while incompatible definitions resolve
//! to the newest stamp and replace the losing schema's rows idempotently so no
//! conflict can stall the stream checkpoint.

mod commit;
mod drop_ops;
mod plan;
mod recover;
mod recover_blob;
mod recover_select;
mod recover_snapshot;
mod recover_stream;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStamp, ReplayStreamHead};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;

use super::apply::{failed, stamp_of, ApplyOutcome};
use super::body::SchemaChange;
use super::Ctx;
use crate::log_sync::relay::RelayClient;
use commit::commit_put;
use drop_ops::{drop_schema, schema_receipt, zero_fence_stamp};
use plan::{plan_put, SchemaPlan};
use recover::{
    collect_window_recovery, reconcile_with_recovery, LoweredWindowData, ReconcileOutcome,
};

#[inline(never)]
pub(super) fn remote_schema<'a>(
    ctx: &'a Ctx<'_>,
    client: Option<&'a RelayClient>,
    stream: &'a str,
    next: &'a ReplayStreamHead,
    header: &'a EntryHeader,
    schema: SchemaChange,
    retained: Option<&'a LogRow>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ApplyOutcome, String>> + Send + 'a>>
{
    Box::pin(remote_schema_inner(
        ctx, client, stream, next, header, schema, retained,
    ))
}

async fn remote_schema_inner(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    schema: SchemaChange,
    retained: Option<&LogRow>,
) -> Result<ApplyOutcome, String> {
    let mgr = ctx.store.schema_manager();
    let _write_guard = mgr.lock_schema_writes().await;
    mgr.ensure_unblocked(&schema.name)
        .await
        .map_err(|error| failed("a schema of another device could not be applied", &error))?;
    if let Some(definition) = schema.definition {
        put_schema(ctx, client, stream, next, header, definition, retained).await
    } else {
        let client = client.ok_or("direct R2 apply does not admit schema drops")?;
        drop_schema(ctx, client, stream, next, header, &schema.name, retained)
            .await
            .map(|()| ApplyOutcome::Applied)
    }
}

struct PreparedReconcile {
    floor_plan: Option<(ReplayStamp, Option<Schema>, ReconcileOutcome)>,
    window_plan: Option<(ReplayStamp, ReplayStamp, Schema, LoweredWindowData)>,
}

async fn put_schema(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    mut definition: Schema,
    retained: Option<&LogRow>,
) -> Result<ApplyOutcome, String> {
    if SchemaCore::prepare_replay_schema(&mut definition).is_err() {
        return Ok(ApplyOutcome::InvalidEntry(
            "a schema entry is not a valid owned schema",
        ));
    }
    let stamp = stamp_of(header);
    let name = definition.name.clone();
    let receipt = schema_receipt(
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
        let plan = plan_put(ctx, &name, &definition, &stamp, (&receipt.0, &receipt.1))
            .await
            .map_err(fail)?;
        let _reconcile_guard = match &plan {
            SchemaPlan::FenceLoser { .. }
            | SchemaPlan::ReconcileLoad { .. }
            | SchemaPlan::Load {
                lowered_window: Some(_),
                ..
            } => Some(
                ctx.store
                    .schema_manager()
                    .lock_schema_reconcile(&name)
                    .await,
            ),
            _ => None,
        };
        let reconciled = prepare_plan_reconcile(
            ctx,
            client,
            (stream, header.seq),
            (&name, &stamp, &receipt),
            &plan,
        )
        .await?;
        let outcome = ctx
            .store
            .mutation_manager()
            .write_replay_at_head(stream, next, async {
                super::apply::stage_retained(ctx, retained).await?;
                commit_put(
                    ctx,
                    &name,
                    definition.clone(),
                    &stamp,
                    (&receipt.0, &receipt.1),
                    reconciled.as_ref(),
                )
                .await
            })
            .await;
        match outcome {
            Ok(_) => return Ok(ApplyOutcome::Applied),
            Err(SchemaError::Blocked(_)) if attempt == 0 => {}
            Err(error) => return Err(fail(error)),
        }
    }
    Err("a schema of another device changed concurrently during replay".into())
}

async fn prepare_plan_reconcile(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    applying: (&str, u64),
    meta: (&str, &ReplayStamp, &([u8; 32], [u8; 32])),
    plan: &SchemaPlan,
) -> Result<Option<PreparedReconcile>, String> {
    // Direct R2 can commit an ordinary schema put locally. Plans that need
    // destructive replacement or recovery from remote history require a relay.
    let Some(client) = client else {
        return match plan {
            SchemaPlan::NoOp
            | SchemaPlan::Load {
                lowered_window: None,
                ..
            } => Ok(None),
            _ => Err("direct R2 cannot apply schema recovery or replacement".into()),
        };
    };
    let (name, stamp, (replace_id, replace_digest)) = meta;
    let fail =
        |error: SchemaError| failed("a schema of another device could not be applied", &error);
    match plan {
        SchemaPlan::ReplaceIncompatible { loser } => {
            let fence = loser.clone().unwrap_or_else(zero_fence_stamp);
            let _ = ctx
                .store
                .schema_manager()
                .drop_replay_schema(name, replace_id, replace_digest, stamp, &fence)
                .await
                .map_err(fail)?;
            Ok(None)
        }
        SchemaPlan::FenceLoser { floor, target, .. } => {
            let rec =
                reconcile_with_recovery(ctx, client, applying, name, floor, target.as_deref())
                    .await?;
            Ok(Some(PreparedReconcile {
                floor_plan: Some((floor.clone(), target.as_deref().cloned(), rec)),
                window_plan: None,
            }))
        }
        SchemaPlan::ReconcileLoad {
            schema,
            floor,
            lowered_window,
            ..
        } => {
            let rec =
                reconcile_with_recovery(ctx, client, applying, name, floor, Some(schema.as_ref()))
                    .await?;
            let window_plan = prepare_window_plan(
                ctx,
                client,
                applying,
                schema.as_ref(),
                lowered_window.as_ref(),
            )
            .await?;
            Ok(Some(PreparedReconcile {
                floor_plan: Some((floor.clone(), Some(schema.as_ref().clone()), rec)),
                window_plan,
            }))
        }
        SchemaPlan::Load {
            schema,
            lowered_window: Some(bounds),
            ..
        } => {
            let window_plan =
                prepare_window_plan(ctx, client, applying, schema.as_ref(), Some(bounds)).await?;
            Ok(Some(PreparedReconcile {
                floor_plan: None,
                window_plan,
            }))
        }
        SchemaPlan::NoOp
        | SchemaPlan::Load {
            lowered_window: None,
            ..
        } => Ok(None),
    }
}

async fn prepare_window_plan(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    applying: (&str, u64),
    schema: &Schema,
    bounds: Option<&(ReplayStamp, ReplayStamp)>,
) -> Result<Option<(ReplayStamp, ReplayStamp, Schema, LoweredWindowData)>, String> {
    let Some((new_drop, old_drop)) = bounds else {
        return Ok(None);
    };
    let win_rec =
        collect_window_recovery(ctx, client, applying, schema, new_drop, old_drop).await?;
    Ok(Some((
        new_drop.clone(),
        old_drop.clone(),
        schema.clone(),
        win_rec,
    )))
}
