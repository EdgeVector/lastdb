//! Apply remote schema puts and drops with author-clock and winner tracking.
//!
//! A schema has a winner row for its newest put or drop and a `drop-winner` row
//! for its newest drop, incompatible replacement, or post-drop recreation.
//! Every schema put or drop is ordered by `ReplayStamp`: compatible additive
//! evolutions preserve existing records, while incompatible definitions resolve
//! to the newest stamp and replace the losing schema's rows idempotently so no
//! conflict can stall the stream checkpoint.

use fold_db::fold_db_core::mutation_manager::{
    ReplayStamp, ReplayStreamHead, SchemaReplayFieldWinners,
};
use fold_db::schema::types::{Schema, SchemaError};
use fold_db::schema::SchemaCore;
use mutation_log::EntryHeader;
use sha2::{Digest, Sha256};

use super::apply::{failed, stamp_of, ApplyOutcome};
use super::body::SchemaChange;
use super::Ctx;

enum SchemaPlan {
    NoOp,
    FenceLoser {
        winner: ReplayStamp,
        loser: ReplayStamp,
    },
    Load {
        schema: Box<Schema>,
        field_winners: SchemaReplayFieldWinners,
        fence_drop: bool,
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
        let mut reconciled_floor = None;
        match &plan {
            SchemaPlan::ReplaceIncompatible { loser } => {
                let fence = loser.clone().unwrap_or_else(zero_fence_stamp);
                ctx.store
                    .schema_manager()
                    .drop_replay_schema(&name, &replace_id, &replace_digest, &stamp, Some(&fence))
                    .await
                    .map_err(fail)?;
            }
            SchemaPlan::FenceLoser { winner, .. } => {
                ctx.store
                    .mutation_manager()
                    .reconcile_replay_schema_floor(&name, winner)
                    .await
                    .map_err(fail)?;
                reconciled_floor = Some(winner.clone());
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
    let existing = ctx.store.schema_manager().get_schema_metadata(name)?;
    if let Some(stored) = existing {
        let stored_fields = manager.replay_schema_field_winners(name).await?;
        let stored_winner = held.as_ref().filter(|bound| beats_entry(bound)).cloned();
        let stored_wins = stored_winner.is_some();
        if let Some((merged, field_winners)) = SchemaCore::merge_replay_update(
            &stored,
            definition,
            held.as_ref(),
            &stored_fields,
            stamp,
        )? {
            return Ok(
                if stored_wins && merged == stored && field_winners == stored_fields {
                    SchemaPlan::NoOp
                } else {
                    SchemaPlan::Load {
                        schema: Box::new(merged),
                        field_winners,
                        fence_drop: false,
                        preserve_fence: None,
                    }
                },
            );
        }
        return Ok(match stored_winner {
            Some(winner) => SchemaPlan::FenceLoser {
                winner,
                loser: stamp.clone(),
            },
            None => SchemaPlan::ReplaceIncompatible { loser: held },
        });
    }
    if drop_held.as_ref().is_some_and(beats_entry) || held.as_ref().is_some_and(beats_entry) {
        return Ok(SchemaPlan::NoOp);
    }
    let field_winners = SchemaCore::replay_field_winners_for(definition, stamp);
    let fence_drop = replaced_here || drop_held.is_some();
    let preserve_fence = if fence_held.is_none() {
        drop_held
    } else {
        None
    };
    Ok(SchemaPlan::Load {
        schema: Box::new(definition.clone()),
        field_winners,
        fence_drop,
        preserve_fence,
    })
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
        SchemaPlan::FenceLoser { winner, loser } => {
            if reconciled_floor != Some(&winner) {
                return Err(SchemaError::Blocked(
                    "schema winner changed during replay; retrying floor reconciliation".into(),
                ));
            }
            manager.accept_replay_schema_fence(name, &loser).await?;
            manager.accept_replay_drop_schema(name, &winner).await?;
            reconcile_fenced_fields(ctx, name).await?;
            Ok(())
        }
        SchemaPlan::Load {
            schema,
            field_winners,
            fence_drop,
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
            if let Some(fence) = preserve_fence {
                manager.accept_replay_schema_fence(name, &fence).await?;
            }
            if fence_drop {
                manager.accept_replay_drop_schema(name, stamp).await?;
            }
            Ok(())
        }
        SchemaPlan::ReplaceIncompatible { .. } => Err(SchemaError::Blocked(
            "schema changed incompatibly during replay; retrying replacement".into(),
        )),
    }
}

/// A schema drop is a paged removal in several transactions, so the head row
/// cannot join it. The removal keeps a receipt that makes it run once, and the
/// head row follows it. A crash between the two repeats the removal as a no-op.
async fn drop_schema(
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
        ctx.store
            .schema_manager()
            .drop_replay_schema(name, &id, &digest, &stamp, Some(&stamp))
            .await?;
        manager
            .write_replay_at_head(stream, next, async {
                manager
                    .observe_replay_time(super::apply::observed_stamp_order(ctx, &stamp))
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

async fn reconcile_fenced_fields(ctx: &Ctx<'_>, name: &str) -> Result<(), SchemaError> {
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

fn zero_fence_stamp() -> ReplayStamp {
    ReplayStamp {
        ordering_ms: 0,
        writer_key: String::new(),
        writer_device: String::new(),
        writer_seq: 0,
    }
}

fn schema_receipt(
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
