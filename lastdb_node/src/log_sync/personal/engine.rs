//! The sync engine of one database, whichever database it is.
//!
//! The engine runs one machinery for the store and database id that a [`SyncDatabase`] names:
//! the spool reader and sender (`outgoing`), the receiver that reads on from each stream's
//! head row and applies with per-part stamps (`incoming`), and, on a device of the owner,
//! snapshot and sweep. It holds no state of its own beyond one turn lock for each home and
//! database id, so one instance can run for each database.
//!
//! Every database of the node runs [`turn_of`], from the one turn (`turn::turn`). Every
//! database reads its grants from the store's signed-log rows; a database with no grants
//! counts only its owner's entries and reads only its owner's streams. On an owner device the
//! turn also decides the proposals its inbox holds and renews the grants that are due, after
//! the read and before the send, so the decisions go up in the same turn, and then sweeps and
//! publishes the database's snapshot.
//!
//! A database that holds an entry this build does not understand on a stream of its owner is
//! paused (`hold`): the turn still sends this device's own entries, and it sweeps nothing and
//! publishes no snapshot. The status names what is not understood.

use std::path::Path;
use std::sync::Arc;

use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::Operation;

use super::turn::TurnOutcome;
use super::{
    catch_up, hold, incoming, is_unborn_403, member_streams, normalize_error, outgoing,
    shared_send, snapshot, snapshot_lane, snapshot_state, sweep, versions, Ctx, SyncDatabase,
};
use crate::host::Host;
use crate::log_sync::database_locks::DatabaseLocks;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// One turn, or one send of the spool, of a database runs at a time, by home and database id.
/// A turn of one database does not wait for a turn of another.
pub(in crate::log_sync) fn turn_lock(
    home: &Path,
    database_id: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    static TURNS: DatabaseLocks = DatabaseLocks::new();
    TURNS.of(home, database_id)
}

/// One sync turn of `target`: list the streams, send what is in the spool, apply what the
/// other streams hold, and, for a database that takes them, sweep the relay and pause a
/// snapshot. Return incoming activity and the next grant renewal deadline.
/// The caller holds the turn lock of the database.
pub(super) async fn turn_of(
    host: &Arc<Host>,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
) -> Result<TurnOutcome, String> {
    let ctx = Ctx { host, target };
    if !ctx.runtime.captures_accepted() {
        let error = CAPTURE_OFF.to_owned();
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    first_snapshot(&ctx, client).await?;
    let (streams, read) = match read_streams(&ctx, client).await {
        Ok(read) => read,
        Err(error) => {
            // The relay gave no listing. What the kept frames say still shows: a database
            // that waits for a newer LastDB says so with no relay in reach.
            let _ = held_now(&ctx, None).await;
            outgoing::record_streams_error(&ctx, &error);
            return Err(error);
        }
    };
    // Read the other streams and send this device's spool; neither side's error stops the
    // other, and a clean read never clears a failed or blocked upload.
    match &read {
        Ok(applied) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                Some(applied.tip),
                None,
                outgoing::owned(&ctx),
            );
        }
        Err(err) => {
            ctx.host.cloud_sync.record_download(
                &ctx.database_id,
                None,
                Some(normalize_error(err)),
                outgoing::owned(&ctx),
            );
        }
    }
    // The streams that wait at an entry this build does not understand. Nothing marks them:
    // they are recomputed here each turn, and the status shows them.
    let held = held_now(&ctx, read.as_ref().ok()).await?;
    // A database that reads behind what the relay kept sends nothing more: the next start
    // replaces its store (`catch_up`), and the restored store holds this device's spool and
    // sends it. Only the stream read (never a concurrent sweep 410) triggers catch-up.
    if let Err(error) = &read {
        if catch_up::behind(error) {
            catch_up::note_behind(host, &ctx.database_id);
            return Err(error.clone());
        }
    }
    // An owner device decides the proposals it holds and renews the grants that are due, so
    // the entries go up with this turn's send. Skip background spool writes while a
    // prepare-stop hold is set so the drain sees a quiet spool.
    let moderated = if ctx.may(Operation::DepositSegment) && read.is_ok() {
        if let Some(_admitted) = crate::prepare_stop::admit() {
            crate::log_sync::incorporate::moderate(&ctx, &streams).await
        } else {
            Ok(crate::log_sync::incorporate::ModerateOutcome::default())
        }
    } else {
        Ok(crate::log_sync::incorporate::ModerateOutcome::default())
    };
    #[cfg(feature = "proof-future-label")]
    crate::log_sync::proof_future::author_if_asked(host, &ctx.database_id).await;
    let sent = send(&ctx, client, &streams).await;
    let clean = sent.is_ok() && read.is_ok();
    let swept = sweep_step(&ctx, client, &streams, &held, clean).await;
    let snapped = snapshot_step(&ctx, client, host, &streams, &held, clean).await;
    let applied = read?;
    let moderated = moderated?;
    sent?;
    swept?;
    snapped?;
    let (shared, has_active_submitters, has_pending_proposals) = share_activity(&ctx).await?;
    Ok(TurnOutcome {
        received: applied.entries > 0,
        renewal_at_ms: moderated.renewal_at_ms,
        inbox_due_at_ms: moderated.inbox_due_at_ms,
        shared,
        has_active_submitters,
        has_pending_proposals,
    })
}

/// The sweep of a turn. A sweep that is due or asked for runs after the send step: the relay
/// then drops every stored file that the newest snapshot and the entries after it do not name.
/// A sweep needs a clean read and send. A failed read may have stopped at a frame we could
/// not keep. We cannot safely trim while a stream waits at an entry we do not understand.
async fn sweep_step(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    held: &[hold::Held],
    clean: bool,
) -> Result<(), String> {
    if let Some(first) = held.first() {
        hold::refuse_sweep(ctx, &first.what());
        Ok(())
    } else if ctx.may(Operation::Trim) && clean && !moving(ctx.host) {
        sweep::run(ctx, client, streams).await
    } else {
        Ok(())
    }
}

/// True while the home moves to Direct Sync, or moved: the relay copy then stays as it is,
/// with no sweep, erase or new snapshot. A home that cannot move keeps its relay upkeep.
fn moving(host: &Host) -> bool {
    host.moved_to_direct()
        || (crate::log_sync::direct_r2::move_offered(host) && !host.cloud_sync.move_refused())
}

/// The snapshot of a turn. A snapshot is paused only after a clean turn: the spool is on the
/// relay and the streams are applied, so the cut holds exactly what the relay holds. Its
/// upload then goes on in the snapshot lane, and the next turns send and read as usual. A
/// paused database publishes no snapshot: its store does not hold what the owner wrote after
/// the entry it waits at.
async fn snapshot_step(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    host: &Arc<Host>,
    streams: &[RelayStream],
    held: &[hold::Held],
    clean: bool,
) -> Result<(), String> {
    if let Some(paused) = hold::pauses_writes(held) {
        hold::refuse_snapshot(ctx, &paused.what());
        Ok(())
    } else if ctx.may(Operation::DepositSegment)
        && clean
        && !crate::prepare_stop::holding()
        && !moving(ctx.host)
    {
        snapshot::run(ctx, client, host, streams).await
    } else {
        Ok(())
    }
}

/// Combine the waits derived from disk with those seen during this turn.
async fn held_now(
    ctx: &Ctx<'_>,
    read: Option<&incoming::Applied>,
) -> Result<Vec<hold::Held>, String> {
    let mut held = hold::held(ctx).await?;
    for one in read.into_iter().flat_map(|applied| &applied.held) {
        if !held.iter().any(|kept| kept.stream == one.stream) {
            held.push(one.clone());
        }
    }
    hold::note(ctx, &held, read.is_some());
    // The LastDB versions the read of this turn saw, kept by stream, and the readout of them.
    let versions = versions::record(ctx, read.map(|applied| &applied.seen)).await;
    ctx.host
        .cloud_sync
        .record_versions(&ctx.database_id, versions, outgoing::owned(ctx));
    Ok(held)
}

/// Classify whether this database is actively shared and needs faster polling:
/// `(shared, has_active_submitters, has_pending_proposals)`.
async fn share_activity(ctx: &Ctx<'_>) -> Result<(bool, bool, bool), String> {
    if ctx.may(Operation::DepositSegment) {
        let now_ms = crate::log_sync::chain_grant::now_ms();
        let book = super::cited::grant_book(&ctx.store).await?;
        let has_active_grants = book.grants().any(|grant| grant.body.until_ms > now_ms);
        let has_active_submitters = book.grants().any(|grant| {
            matches!(
                grant.body.role,
                mutation_log::Role::Submit | mutation_log::Role::Write
            ) && grant.body.until_ms > now_ms
        });
        Ok((has_active_grants, has_active_submitters, false))
    } else {
        let pending = super::cited::has_undecided_mine(&ctx.store).await?;
        Ok((true, false, pending))
    }
}

/// The send step of a turn. A node that may send log segments sends its entries; any other
/// node sends its proposals.
async fn send(ctx: &Ctx<'_>, client: &RelayClient, streams: &[RelayStream]) -> Result<(), String> {
    if ctx.may(Operation::DepositSegment) {
        outgoing::run(ctx, client, streams).await
    } else {
        shared_send::member(ctx, client, streams).await
    }
}

/// Send what was written since the send step of this turn. A sweep that reads a long log calls
/// it between pages, so that a new write or grant does not wait for the end of the sweep. The
/// sweep stays safe: each drop names the stream heads it read, and the relay refuses it once one
/// moved. An error here does not end the sweep: the next turn sends again.
pub(super) async fn send_waiting(ctx: &Ctx<'_>, client: &RelayClient) {
    let status = ctx.runtime.accepted_status();
    if status.head > status.acked && !status.snapshot_required {
        if let Err(error) = Box::pin(send_spool(ctx, client)).await {
            tracing::debug!(target: "lastdbd::log_sync", %error, "a send during a sweep failed; the next turn sends again");
        }
    }
}

/// A home that held data before it began to capture its writes names its first snapshot
/// before anything else goes up: until it does, the spool is not read for upload.
async fn first_snapshot(ctx: &Ctx<'_>, client: &RelayClient) -> Result<(), String> {
    if !ctx.runtime.accepted_status().snapshot_required {
        return Ok(());
    }
    let first = if ctx.may(Operation::DepositSegment) {
        snapshot::run_first(ctx, client).await
    } else {
        Err(NO_FIRST_SNAPSHOT.to_owned())
    };
    if let Err(error) = &first {
        outgoing::record_pre_send_error(ctx, error);
    }
    first
}

/// The read step: the owner's streams and the streams of every member a grant let propose,
/// and the listing the send step uses. A read that fails after the listing keeps the listing,
/// so the send step still runs. A relay that does not hold the creation yet answers `HTTP 403` to
/// the owner's first device, whose first send puts the creation up: that is an empty relay, not
/// an error ([`unborn`]).
async fn read_streams(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<(Vec<RelayStream>, Result<incoming::Applied, String>), String> {
    match incoming::receive(ctx, client, false).await {
        Ok(read) => Ok(read),
        Err(error) => {
            if unborn(ctx, &error).await? {
                Ok((Vec::new(), Ok(incoming::Applied::default())))
            } else {
                Err(error)
            }
        }
    }
}

/// Only the send step of a turn of `target`: list the streams and send what the spool holds.
/// It does not read the other streams, sweep the relay or pause a snapshot. The caller holds
/// the turn lock of the database.
pub(super) async fn send_spool_of(
    host: &Host,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
) -> Result<(), String> {
    let ctx = Ctx { host, target };
    if !ctx.runtime.captures_accepted() {
        let error = CAPTURE_OFF.to_owned();
        outgoing::record_pre_send_error(&ctx, &error);
        return Err(error);
    }
    if ctx.runtime.accepted_status().snapshot_required {
        // A home that held data before it began to capture names its first snapshot before the
        // spool is read for upload. That is not part of the send step.
        let error = "the first snapshot is not named yet, so the spool is not read for upload";
        outgoing::record_pre_send_error(&ctx, error);
        return Err(error.to_owned());
    }
    send_spool(&ctx, client).await
}

/// List the streams and send what the spool holds.
async fn send_spool(ctx: &Ctx<'_>, client: &RelayClient) -> Result<(), String> {
    let streams = match member_streams::list(ctx, client).await {
        Ok(listed) => listed.streams,
        Err(error) => {
            if !unborn(ctx, &error).await? {
                outgoing::record_streams_error(ctx, &error);
                return Err(error);
            }
            Vec::new()
        }
    };
    send(ctx, client, &streams).await
}

/// True while the spool of the database `database_id` in `home`, a snapshot request, or a
/// sweep holds work for the sync loop. `runtime` is the spool of its store. Only an owner
/// device files a snapshot request or a sweep.
pub(super) fn pending_of(home: &Path, runtime: &PackRuntime, database_id: &str) -> bool {
    let status = runtime.accepted_status();
    status.head > status.acked || status.snapshot_required || requests_pending(home, database_id)
}

/// True while a snapshot request or a sweep of the database `database_id` in `home` waits for
/// the sync loop. A request or sweep that waits behind a running snapshot does not wake the
/// loop: it would spin until the upload ends. The end of the lane is the next turn.
pub(super) fn requests_pending(home: &Path, database_id: &str) -> bool {
    !snapshot_lane::busy_for(&snapshot_lane::key_for(home, database_id))
        && (snapshot_state::requested(home, database_id) || sweep::pending(home, database_id))
}

/// A database that takes no snapshots cannot name a first one for writes made before it
/// captured them.
const NO_FIRST_SNAPSHOT: &str = "this shared database holds writes from before it signed them \
                                 in the commit; copy its records to a new database";

/// A store that does not capture its writes has no spool to send. The default database
/// captures once the node starts with a relay configured.
const CAPTURE_OFF: &str = "local capture is off: the node must restart with a relay configured";

/// Every stream of the database on the relay, for the snapshot of an owner device. `None` when
/// the relay does not know the database yet ([`unborn`]).
pub(super) async fn list_streams(
    ctx: &Ctx<'_>,
    client: &RelayClient,
) -> Result<Option<Vec<RelayStream>>, String> {
    // Publishing or erasing a snapshot needs a fresh, authorized relay listing.
    match client.authoritative_streams(&ctx.database_id).await {
        Ok(streams) => Ok(Some(streams)),
        Err(error) => {
            if unborn(ctx, &error).await? {
                Ok(None)
            } else {
                Err(error)
            }
        }
    }
}

/// True when `error` is the relay's answer for a database it does not hold yet, given to an
/// owner who has not written anywhere: an empty relay. A payment refusal is not one. A store
/// that already holds the head of a stream other than the creation's read or sent it on a relay,
/// so for it the same answer is an error.
async fn unborn(ctx: &Ctx<'_>, error: &str) -> Result<bool, String> {
    if !ctx.may(Operation::DepositSegment) || !is_unborn_403(error) {
        return Ok(false);
    }
    let creation_stream = format!("{}:{}", ctx.owner_hex, ctx.creation_device_hex);
    let synced = ctx
        .store
        .mutation_manager()
        .has_replay_stream_head_beside(&creation_stream)
        .await
        .map_err(|error| format!("the stream heads could not be checked: {error}"))?;
    Ok(!synced)
}
