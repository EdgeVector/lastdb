//! Apply the change of an entry of another device to the store, with the stamp of the entry.
//!
//! A record has three parts: the fields, the file and the inline file. The
//! store keeps the stamp of the newest write of each part beside the record.
//! An entry replaces the fields when its stamp is above the stamp of the fields,
//! and a part it sets or clears when its stamp is above the stamp of that part.
//! A delete is a write of all three. That rule does not depend on the order in
//! which entries arrive: an older write that arrives after a newer one, or after
//! a delete, changes nothing it is older than.
//!
//! A write made on this device gets its stamps in the transaction that commits
//! it, so this module handles only the entries of other devices. Each is applied
//! by [`remote`], and the head row of its stream is written in the same
//! transaction as the record.

mod prepare;
mod prepare_chunked;

use std::path::Path;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStamp, ReplayStreamHead};
use fold_db::schema::types::{Mutation, SchemaError};
use mutation_log::EntryHeader;

use super::body::Change;
use super::{apply_schema, Ctx};

pub(super) use prepare::{
    clamp_member_order, failed, head_of, local_member_replay_ceiling, observed_stamp_order,
    prepare, stamp_of,
};
use prepare::{invalid_record_error, observed_order};

const RETAINED: &str = disk_format::kv::SIGNED_LOG_DATA_RETAINED_PREFIX;

/// The exact signed frame of an applied body with additive members, keyed by entry identity.
pub(super) fn retained_frame(header: &EntryHeader) -> LogRow {
    LogRow {
        key: format!("{RETAINED}{}", header.id().to_hex()),
        value: Some(header.frame().to_vec()),
    }
}

/// Advance a stream head and the replay clock for an entry that changes no record: one that is
/// already superseded, or a shared database entry of another kind. `rows` commit with the head.
pub(super) async fn at_head(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    rows: &[LogRow],
) -> Result<(), String> {
    at_head_retaining(ctx, stream, next, header, rows, None).await
}

/// Advance a stream head while retaining an additive signed frame in the same transaction.
pub(super) async fn at_head_retaining(
    ctx: &Ctx<'_>,
    stream: &str,
    next: &ReplayStreamHead,
    header: &EntryHeader,
    rows: &[LogRow],
    retained: Option<&LogRow>,
) -> Result<(), String> {
    let manager = ctx.store.mutation_manager();
    let observed = observed_order(ctx, header.signer, header.time_ms);
    manager
        .write_replay_at_head(stream, next, async {
            manager.observe_replay_time(observed).await?;
            stage(ctx, rows, retained).await
        })
        .await
        .map(|_| ())
        .map_err(|error| failed("an entry of another stream could not be applied", &error))
}

/// Stage signed-log rows in the open replay transaction.
async fn stage(
    ctx: &Ctx<'_>,
    rows: &[LogRow],
    retained: Option<&LogRow>,
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    if !rows.is_empty() {
        manager.stage_signed_log_rows(rows).await?;
    }
    if let Some(row) = retained {
        manager
            .stage_signed_log_rows(std::slice::from_ref(row))
            .await?;
    }
    Ok(())
}

pub(super) async fn stage_retained(
    ctx: &Ctx<'_>,
    retained: Option<&LogRow>,
) -> Result<(), SchemaError> {
    stage(ctx, &[], retained).await
}

/// What [`remote`] found when applying a remote entry.
pub(super) enum ApplyOutcome {
    Applied,
    InvalidEntry(&'static str),
    /// A member record names a schema this node does not hold yet; defer only this
    /// stream so it retries once the owner's schema entry arrives.
    MissingSchema,
}

/// A verified, opened direct record entry ready to stage in a replay batch.
pub(super) struct ReplayRecord {
    pub(super) stamp: ReplayStamp,
    pub(super) mutation: Mutation,
}

/// Apply consecutive plain record entries and advance their stream once.  The
/// caller has already checked signatures and chain order for every entry.
#[inline(never)]
pub(super) fn records_at_head<'a>(
    ctx: &'a Ctx<'_>,
    stream: &'a str,
    first_seq: u64,
    next: &'a ReplayStreamHead,
    records: Vec<ReplayRecord>,
    earlier_paused: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(records_at_head_inner(
        ctx,
        stream,
        first_seq,
        next,
        records,
        earlier_paused,
    ))
}

async fn records_at_head_inner(
    ctx: &Ctx<'_>,
    stream: &str,
    first_seq: u64,
    next: &ReplayStreamHead,
    records: Vec<ReplayRecord>,
    earlier_paused: bool,
) -> Result<(), String> {
    for record in &records {
        ctx.store
            .schema_manager()
            .ensure_unblocked(&record.mutation.schema_name)
            .await
            .map_err(|error| failed("a record of another device could not be applied", &error))?;
    }
    let manager = ctx.store.mutation_manager();
    manager
        .write_replay_batch_at_head(stream, first_seq, next, async {
            for record in records {
                let by_member = record.stamp.signer != ctx.owner_hex;
                apply_record(
                    ctx,
                    &record.stamp,
                    record.mutation,
                    &[],
                    None,
                    (by_member, earlier_paused),
                )
                .await?;
            }
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(|error| failed("entries of another stream could not be applied", &error))
}

/// Verified remote direct entry ready for [`remote`].
pub(super) struct RemoteEntry<'a> {
    pub(super) client: Option<&'a crate::log_sync::relay::RelayClient>,
    pub(super) stream: &'a str,
    pub(super) next: &'a ReplayStreamHead,
    pub(super) header: &'a EntryHeader,
    pub(super) change: Change,
    pub(super) blob: Option<&'a Path>,
    pub(super) rows: &'a [LogRow],
    pub(super) earlier_paused: bool,
    pub(super) retained: Option<&'a LogRow>,
}

/// Apply an entry of another device. The record write, its winner row, the
/// signed-log `rows` and the head row of the stream are one transaction, so a
/// restart replays nothing. Only a record write carries rows.
#[inline(never)]
pub(super) fn remote<'a>(
    ctx: &'a Ctx<'_>,
    entry: RemoteEntry<'a>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ApplyOutcome, String>> + Send + 'a>>
{
    Box::pin(remote_inner(ctx, entry))
}

async fn remote_inner(ctx: &Ctx<'_>, entry: RemoteEntry<'_>) -> Result<ApplyOutcome, String> {
    let RemoteEntry {
        client,
        stream,
        next,
        header,
        change,
        blob,
        rows,
        earlier_paused,
        retained,
    } = entry;
    let manager = ctx.store.mutation_manager();
    let stamp = stamp_of(header);
    let by_member = header.signer != ctx.owner_key();
    match change {
        Change::Record(mut record) => {
            if let Some(reason) = prepare(ctx, &mut record, header, blob)? {
                return Ok(ApplyOutcome::InvalidEntry(reason));
            }
            for attempt in 0..2 {
                ctx.store
                    .schema_manager()
                    .ensure_unblocked(&record.mutation.schema_name)
                    .await
                    .map_err(|error| {
                        failed("a record of another device could not be applied", &error)
                    })?;
                match manager
                    .write_replay_at_head(
                        stream,
                        next,
                        apply_record(
                            ctx,
                            &stamp,
                            record.mutation.clone(),
                            rows,
                            retained,
                            (by_member, earlier_paused),
                        ),
                    )
                    .await
                {
                    Ok(_) => return Ok(ApplyOutcome::Applied),
                    Err(SchemaError::Blocked(_))
                        if attempt == 0
                            && ctx
                                .store
                                .schema_manager()
                                .is_schema_blocked(&record.mutation.schema_name)
                                .unwrap_or(false) => {}
                    Err(error) => {
                        if (by_member || earlier_paused)
                            && matches!(error, SchemaError::NotFound(_))
                        {
                            return Ok(ApplyOutcome::MissingSchema);
                        }
                        if let Some(reason) = invalid_record_error(&error, by_member) {
                            return Ok(ApplyOutcome::InvalidEntry(reason));
                        }
                        return Err(failed(
                            "a record of another device could not be applied",
                            &error,
                        ));
                    }
                }
            }
            Err("a record of another device remained blocked by an active schema drop".into())
        }
        Change::Schema(_) if !rows.is_empty() => Ok(ApplyOutcome::InvalidEntry(
            "an entry that decides a proposal is not a record write",
        )),
        Change::Schema(schema) => {
            apply_schema::remote_schema(ctx, client, stream, next, header, *schema, retained).await
        }
    }
}

/// The last-writer rule for one record entry of another device.
async fn apply_record(
    ctx: &Ctx<'_>,
    stamp: &ReplayStamp,
    mutation: Mutation,
    rows: &[LogRow],
    retained: Option<&LogRow>,
    (by_member, earlier_paused): (bool, bool),
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    // Raise the author clock past this entry, so a write made here after it is
    // above it. Member entries are clamped to wall clock + 5 minutes.
    let observed = observed_stamp_order(ctx, stamp);
    manager.observe_replay_time(observed).await?;
    stage(ctx, rows, retained).await?;
    if !schema_holds(ctx, &mutation, stamp, (by_member, earlier_paused)).await? {
        return Ok(());
    }
    manager.merge_replay_record(mutation, stamp).await
}

/// True when the schema of a record entry is installed. False when a schema drop
/// covers `stamp` (or no earlier stream paused in this pass), so the entry changes nothing.
async fn schema_holds(
    ctx: &Ctx<'_>,
    mutation: &Mutation,
    stamp: &ReplayStamp,
    (by_member, earlier_paused): (bool, bool),
) -> Result<bool, SchemaError> {
    if ctx
        .store
        .schema_manager()
        .resolve_schema(&mutation.schema_name)
        .await?
        .is_some()
    {
        return Ok(true);
    }
    let dropped = ctx
        .store
        .mutation_manager()
        .is_replay_schema_dropped_at(&mutation.schema_name, stamp, !earlier_paused)
        .await?;
    if dropped {
        Ok(false)
    } else if by_member || earlier_paused {
        Err(SchemaError::NotFound(mutation.schema_name.clone()))
    } else {
        Err(SchemaError::InvalidData(format!(
            "Schema '{}' not found",
            mutation.schema_name
        )))
    }
}
