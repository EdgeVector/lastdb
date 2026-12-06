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

use std::path::Path;

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStamp, ReplayStreamHead};
use fold_db::schema::types::{FileWrite, Mutation, SchemaError};
use mutation_log::{EntryHash, EntryHeader, SealOpener};

use super::body::{Change, RecordChange, RecordFile};
use super::{apply_schema, files, Ctx};

/// The stamp an entry gives its record: the order value, then the node key, the
/// device id and the sequence number. This is the order of the store's stamp row.
pub(super) fn stamp_of(header: &EntryHeader) -> ReplayStamp {
    ReplayStamp {
        ordering_ms: header.lamport,
        writer_key: header.node_key.to_hex(),
        writer_device: header.device_id.to_hex(),
        writer_seq: header.writer_seq,
    }
}

pub(super) fn failed(what: &str, error: &SchemaError) -> String {
    format!("{what}: {error}")
}

/// Maximum amount by which a remote non-owner member's entry may pull an owner's
/// local author clock ahead of wall clock time (5 minutes).
pub(super) const MAX_MEMBER_CLOCK_SKEW_MS: u64 = relay_protocol::MAX_MEMBER_FUTURE_SKEW_MS;

/// Maximum amount by which any remote entry (including an owner entry) may pull a
/// non-owner member's local author clock ahead of wall clock time (3.5 minutes — 30 seconds
/// below the 4-minute client pre-spool guard and 90 seconds below the relay's 5-minute ceiling).
pub(super) const MAX_LOCAL_MEMBER_REPLAY_SKEW_MS: u64 =
    crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS - 30_000;

/// Current wall-clock ceiling for remote timestamps replayed on a non-owner member node.
pub(super) fn local_member_replay_ceiling() -> u64 {
    crate::log_sync::chain_grant::now_ms().saturating_add(MAX_LOCAL_MEMBER_REPLAY_SKEW_MS)
}

/// Clamp a remote member's ordering timestamp against local wall clock time (5 minutes).
pub(super) fn clamp_member_order(order_ms: u64) -> u64 {
    let ceiling = crate::log_sync::chain_grant::now_ms().saturating_add(MAX_MEMBER_CLOCK_SKEW_MS);
    order_ms.min(ceiling)
}

/// Ordering timestamp passed to `observe_replay_time`:
/// - On a non-owner member node, every remote entry (including owner entries) is clamped below
///   the member pre-spool skew ceiling so an owner with a fast clock cannot wedge the member's
///   spool against the relay's 5-minute `entries.lamport` guard.
/// - On an owner node, owner entries are trusted as-is while non-owner member entries are clamped
///   to wall clock + 5 minutes.
pub(super) fn observed_order(ctx: &Ctx<'_>, signer: mutation_log::NodeKey, order_ms: u64) -> u64 {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        order_ms.min(local_member_replay_ceiling())
    } else if signer == ctx.owner_key() {
        order_ms
    } else {
        clamp_member_order(order_ms)
    }
}

/// Ordering timestamp for a `ReplayStamp`, applying the same local-member and remote-member
/// clock-skew bounds as [`observed_order`].
pub(super) fn observed_stamp_order(ctx: &Ctx<'_>, stamp: &ReplayStamp) -> u64 {
    if !ctx.may(mutation_log::Operation::DepositSegment) {
        stamp.ordering_ms.min(local_member_replay_ceiling())
    } else if stamp.writer_key == ctx.publisher_hex {
        stamp.ordering_ms
    } else {
        clamp_member_order(stamp.ordering_ms)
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
    let manager = ctx.store.mutation_manager();
    let observed = observed_order(ctx, header.node_key, header.lamport);
    manager
        .write_replay_at_head(stream, next, async {
            manager.observe_replay_time(observed).await?;
            stage(ctx, rows).await
        })
        .await
        .map(|_| ())
        .map_err(|error| failed("an entry of another stream could not be applied", &error))
}

/// Stage signed-log rows in the open replay transaction.
async fn stage(ctx: &Ctx<'_>, rows: &[LogRow]) -> Result<(), SchemaError> {
    if rows.is_empty() {
        return Ok(());
    }
    ctx.store
        .mutation_manager()
        .stage_signed_log_rows(rows)
        .await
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
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(records_at_head_inner(ctx, stream, first_seq, next, records))
}

async fn records_at_head_inner(
    ctx: &Ctx<'_>,
    stream: &str,
    first_seq: u64,
    next: &ReplayStreamHead,
    records: Vec<ReplayRecord>,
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
                let by_member = record.stamp.writer_key != ctx.publisher_hex;
                apply_record(ctx, &record.stamp, record.mutation, &[], (by_member, false)).await?;
            }
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(|error| failed("entries of another stream could not be applied", &error))
}

/// Verified remote direct entry ready for [`remote`].
pub(super) struct RemoteEntry<'a> {
    pub(super) client: &'a crate::log_sync::relay::RelayClient,
    pub(super) stream: &'a str,
    pub(super) next: &'a ReplayStreamHead,
    pub(super) header: &'a EntryHeader,
    pub(super) change: Change,
    pub(super) blob: Option<&'a Path>,
    pub(super) rows: &'a [LogRow],
    pub(super) earlier_paused: bool,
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
    } = entry;
    let manager = ctx.store.mutation_manager();
    let stamp = stamp_of(header);
    let by_member = header.node_key != ctx.owner_key();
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
            apply_schema::remote_schema(ctx, client, stream, next, header, *schema).await
        }
    }
}

/// Classify a store error from applying a remote record entry: return an invalid-entry
/// reason when the entry itself is malformed so only the offending stream freezes, and
/// `None` for local storage, I/O, or transient errors.
fn invalid_record_error(error: &SchemaError, by_member: bool) -> Option<&'static str> {
    match error {
        SchemaError::RecordTooLarge { .. } => {
            Some("a record write exceeds the store record size limit")
        }
        SchemaError::InvalidField(_) if by_member => {
            Some("a member's record carries an invalid field")
        }
        SchemaError::InvalidData(msg)
            if by_member
                && (msg.starts_with("the record write is refused:")
                    || msg.starts_with("a mutation requires a stable id")) =>
        {
            Some("a member's record write is invalid")
        }
        _ => None,
    }
}

/// Put the file bytes of a record write into the mutation. Returns an invalid-entry
/// reason when the sealed blob does not open or does not match the signed marker;
/// returns `Err` only for local disk or store failures.
pub(super) fn prepare(
    ctx: &Ctx<'_>,
    change: &mut RecordChange,
    header: &EntryHeader,
    blob: Option<&Path>,
) -> Result<Option<&'static str>, String> {
    match &change.file {
        RecordFile::Keep => {}
        RecordFile::Clear => change.mutation.file_write = Some(FileWrite::Clear),
        RecordFile::Put(marker) => {
            let path = blob.ok_or_else(|| "a fetched record file is missing on disk".to_owned())?;
            let sealed = std::fs::read(path)
                .map_err(|error| format!("cannot read a fetched record file: {error}"))?;
            let Some(plain) = ctx.sealer.open(header, &sealed) else {
                return Ok(Some("a record file blob does not open"));
            };
            if !files::is_file_of(&plain, marker) {
                return Ok(Some("the file of a record does not match its entry"));
            }
            let write = ctx
                .store
                .db_ops()
                .records()
                .seal_record_file(&plain, marker.name.clone(), marker.media_type.clone())
                .map_err(|error| format!("a record file could not be sealed: {error}"))?;
            if !matches!(&write, FileWrite::Put(sealed) if sealed.marker() == marker) {
                return Ok(Some("the file marker of a record is not canonical"));
            }
            change.mutation.file = Some(marker.clone());
            change.mutation.file_write = Some(write);
        }
    }
    change.mutation.inline_write = change.inline.take();
    Ok(None)
}

/// The last-writer rule for one record entry of another device.
async fn apply_record(
    ctx: &Ctx<'_>,
    stamp: &ReplayStamp,
    mutation: Mutation,
    rows: &[LogRow],
    (by_member, earlier_paused): (bool, bool),
) -> Result<(), SchemaError> {
    let manager = ctx.store.mutation_manager();
    // Raise the author clock past this entry, so a write made here after it is
    // above it. Member entries are clamped to wall clock + 5 minutes.
    let observed = observed_stamp_order(ctx, stamp);
    manager.observe_replay_time(observed).await?;
    stage(ctx, rows).await?;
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

/// The hash of an entry as the head row names it.
pub(super) fn head_of(header: &EntryHeader, hash: &EntryHash) -> ReplayStreamHead {
    ReplayStreamHead {
        seq: header.writer_seq,
        hash: hash.to_hex(),
        order: header.lamport,
        frozen: false,
    }
}
