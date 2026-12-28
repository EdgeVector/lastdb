//! Steps 3 to 5 of the catch-up: the move of the installed snapshot is marked as begun
//! ([`hand_over`]) and the start opens the stores again; the open of the store moves the files in
//! (`crate::snapshot_move`); then the store is adopted with the kept stream, and the own
//! entries it lacks are applied ([`finish`]): the node serves the database after that, or once
//! the relay cannot be reached.

use fold_db::fold_db_core::mutation_manager::LogRow;

use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::{adopt, SnapshotBase};
use super::super::snapshot_state::file_of;
use super::super::{cited, incoming, normalize_error, outgoing, Ctx};
use super::mark::{clear, now_ms, waits, write_mark, Mark, Own, KEPT};
use super::{behind, Place};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// Signed-log rows staged in one commit.
const ROWS: usize = 500;
/// Steps 4 and 5, on the store that holds the installed snapshot: adopt it with the kept
/// stream, then apply the own entries it does not hold yet.
pub(super) async fn adopt_and_apply(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    base: &SnapshotBase,
    own: Option<Own>,
) -> Result<(), crate::log_sync::relay::CallError> {
    let (host, id) = (ctx.host, ctx.database_id.as_str());
    let home = &host.home;
    // The files are the owner's signed snapshot of this database: a creation they hold is its creation.
    if let Some(held) = cited::creation(&ctx.store).await? {
        if held.id() != ctx.creation_entry.id() {
            return Err("the snapshot of this database holds another creation".into());
        }
    }
    let stream = own
        .as_ref()
        .map(|own| super::mark::own_stream(own, &file_of(home, id, KEPT)))
        .transpose()?;
    adopt(ctx, base, stream).await?;
    cited::keep_creation(&ctx.store, &ctx.creation_entry).await?;
    tracing::info!(
        target: "lastdbd::log_sync",
        database = %id,
        seq = base.seq,
        files = base.files,
        own_head = own.as_ref().map_or(0, |own| own.head.seq),
        unsent = own.as_ref().map_or(0, |own| own.unsent.len()),
        "a database behind the relay took the newest snapshot and kept its own stream"
    );
    let Some(own) = own else {
        clear(host, id)?;
        if let Err(error) = pull_tail(ctx, client).await {
            if behind(&error.message) {
                let mark = Mark::Behind {
                    cause: None,
                    at_ms: now_ms(),
                };
                write_mark(host, id, &mark)?;
            } else {
                write_mark(host, id, &Mark::Applying { through: 0 })?;
                waits(host, id, 0, &error);
            }
            return Err(error);
        }
        return Ok(());
    };
    let through = own.head.seq;
    let rows: Vec<LogRow> = own
        .mine
        .into_iter()
        .filter(|(key, _)| {
            key.starts_with("share/mine/")
                || key.starts_with(crate::log_sync::grant_operation::PREFIX)
        })
        .map(|(key, value)| LogRow {
            key,
            value: Some(value),
        })
        .collect();
    for part in rows.chunks(ROWS) {
        ctx.store
            .mutation_manager()
            .stage_signed_log_rows(part)
            .await
            .map_err(|error| {
                format!("kept proposal and grant operation rows could not be restored: {error}")
            })?;
    }
    write_mark(host, id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(home, id, KEPT));
    finish(ctx, client, through).await
}

/// Pull remote streams once after snapshot adoption or non-snapshot join, updating download
/// telemetry and returning any relay or apply error to the caller.
pub(in crate::log_sync::personal) async fn pull_tail(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<(), crate::log_sync::relay::CallError> {
    let owned = outgoing::owned(ctx);
    match incoming::receive(ctx, client, false).await {
        Ok((_, Ok(applied))) => {
            ctx.host
                .cloud_sync
                .record_download(&ctx.database_id, Some(applied.tip), None, owned);
            Ok(())
        }
        Ok((_, Err(error))) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                None,
                Some(normalize_error(&error.message)),
                owned,
            );
            tracing::warn!(
                target: "lastdbd::log_sync",
                database = %ctx.database_id,
                %error,
                "initial tail pull after join or snapshot adoption did not complete"
            );
            Err(error)
        }
        Err(error) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                None,
                Some(normalize_error(&error.message)),
                owned,
            );
            tracing::warn!(
                target: "lastdbd::log_sync",
                database = %ctx.database_id,
                %error,
                "initial tail pull after join or snapshot adoption did not complete"
            );
            Err(error)
        }
    }
}

/// Step 5, and the end of the catch-up: the store holds what every entry this device signed
/// wrote, through `through`, and the mark goes. A start calls it before the node serves, and a
/// turn of a running node calls it for a mark that says `applying`.
///
/// A start does not serve the database before this ends while the relay answers: a write
/// that this device made and the relay holds is in the store when the first request reads
/// it. On `Err` the mark stays and the node serves the store as it is: the relay could not be
/// reached, or it refused the read, or an entry of this device waits for one the relay does
/// not hold. `/api/v2/status` then says `applying`, the cause and whether the relay was reached
/// ([`waits`]), and the next turn that reaches the relay reads on. An error that says the
/// store is behind again is the caller's to act on.
pub(super) async fn finish(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), crate::log_sync::relay::CallError> {
    match read_back(ctx, client, through).await {
        Ok(()) => clear(ctx.host, &ctx.database_id).map_err(Into::into),
        Err(error) => {
            if !behind(&error.message) {
                waits(ctx.host, &ctx.database_id, through, &error);
            }
            Err(error)
        }
    }
}

/// [`apply_own`], again while it says the relay holds more of this device's entries and each
/// pass applied some. One pass reads every entry the relay holds; one that cites an entry of
/// another stream waits for a later pass. A pass that applied none ends it: the next turn reads on.
async fn read_back(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), crate::log_sync::relay::CallError> {
    let mut before = None;
    loop {
        let Some((held, relay)) = apply_own(ctx, client, through).await? else {
            return Ok(());
        };
        if before.is_some_and(|before| held <= before) {
            return Err(crate::log_sync::relay::CallError::text(format!(
                "this device's own entries are applied through {held} and the relay holds them \
                 through {relay}; the next turn reads on"
            )));
        }
        before = Some(held);
    }
}

/// One pass of step 5: read this device's own entries that the relay holds after the store's
/// position, as the entries of any stream, then apply the entries its spool holds, through
/// `through`. `Ok(None)`: all of them are applied. `Ok(Some((held, relay)))`: the store holds
/// them through `held` and the relay holds them through `relay`, so there is more to read.
/// `Err`: the relay did not answer, or refused, or an entry could not be applied.
async fn apply_own(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<Option<(u64, u64)>, crate::log_sync::relay::CallError> {
    let (streams, applied) = incoming::receive(ctx, client, true).await?;
    let applied = applied?;
    ctx.host.cloud_sync.record_download(
        &ctx.database_id,
        Some(applied.tip),
        None,
        outgoing::owned(ctx),
    );
    let relay = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    let held = ctx.own_head().await?;
    if held.as_ref().is_some_and(|head| head.paused) {
        // The stream carried an entry that is not valid. It is not read again, here or anywhere.
        return Ok(None);
    }
    let held = held.map_or(0, |head| head.seq);
    if held < relay.min(through) {
        return Ok(Some((held, relay)));
    }
    incoming::apply_spooled(ctx, client, through)
        .await
        .map(|()| None)
        .map_err(crate::log_sync::relay::CallError::from)
}

/// Step 3: the snapshot is installed and the own stream is kept, and the store that is open is
/// the old one. Mark the move as begun: the start closes every store and opens them again
/// before it serves, and that open moves the files in (`crate::snapshot_move`). A failed move
/// preserves any unfinished own replay, and the node serves the store it has.
pub(super) fn hand_over(
    host: &Host,
    database_id: &str,
    place: &Place,
    applying: Option<u64>,
) -> Result<(), String> {
    let home = &host.home;
    let Err(error) = crate::snapshot_move::begin(&place.store) else {
        return Ok(());
    };
    let cause = format!("the move of the snapshot could not begin: {error}");
    if error.may_have_begun() {
        return Err(cause);
    }
    let mark = super::pending(applying, cause.clone());
    write_mark(host, database_id, &mark)?;
    let _ = manifest::remove_tree(&place.staging());
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    Err(cause)
}
