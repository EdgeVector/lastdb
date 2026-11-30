//! Steps 3 to 5 of the catch-up: the move of the installed snapshot is marked as begun
//! ([`hand_over`]) and the start opens the stores again; the open of the store moves the files in
//! (`crate::snapshot_move`); then the store is adopted with the kept stream, and the own
//! entries it lacks are applied ([`finish`]): the node serves the database after that, or once
//! the relay cannot be reached.

use std::time::{Duration, Instant};

use fold_db::fold_db_core::mutation_manager::LogRow;
use mutation_log::entry_hash;

use super::super::database::GrantSource;
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::{adopt, SnapshotBase};
use super::super::snapshot_state::file_of;
use super::super::{cited, incoming, Ctx};
use super::mark::{clear, now_ms, say, waits, write_mark, Mark, Own, KEPT};
use super::{behind, Place};
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// Signed-log rows staged in one commit.
const ROWS: usize = 500;
/// How long a start waits for the alternate-key lookups of a store that a snapshot replaced.
const LOOKUPS: Duration = Duration::from_secs(600);
/// How long the wait rests while a key is built.
const LOOKUPS_REST: Duration = Duration::from_millis(200);

/// Step 6, in a start: wait until the alternate-key lookups of the store are ready. They are
/// kept on this device only and were derived from the store that the snapshot replaced, so
/// LastDB builds each declared key again from the new store. The node serves after this, so
/// no read through a key sees it half built. A store that declares no key is ready at once.
/// After [`LOOKUPS`] the node serves anyway, and a read through a key waits as it does on any
/// day (`alternate key catching up`).
pub(super) async fn lookups_ready(ctx: &Ctx<'_>) {
    let started = Instant::now();
    loop {
        match ctx.store.alternate_keys_caught_up().await {
            Ok(true) => break,
            Ok(false) if started.elapsed() < LOOKUPS => tokio::time::sleep(LOOKUPS_REST).await,
            Ok(false) => {
                tracing::warn!(target: "lastdbd::log_sync", database = %ctx.database_id, "the alternate-key lookups of a restored store are not ready; the node serves");
                return;
            }
            Err(error) => {
                tracing::warn!(target: "lastdbd::log_sync", database = %ctx.database_id, %error, "the alternate-key lookups of a restored store could not be checked");
                return;
            }
        }
    }
    say(&ctx.database_id, "lookups");
}

/// Steps 4 and 5, on the store that holds the installed snapshot: adopt it with the kept
/// stream, then apply the own entries it does not hold yet.
pub(super) async fn adopt_and_apply(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    base: &SnapshotBase,
    own: Option<Own>,
) -> Result<(), String> {
    let (host, id) = (ctx.host, ctx.database_id.as_str());
    let home = &host.home;
    // The files are the owner's signed snapshot of this database: a birth they hold is its birth.
    if let Some(held) = cited::birth(&ctx.store).await? {
        if entry_hash(&held).ok() != entry_hash(&ctx.birth_entry).ok() {
            return Err("the snapshot of this database holds another birth".into());
        }
    }
    let stream = own
        .as_ref()
        .map(|own| own.stream(&file_of(home, id, KEPT)))
        .transpose()?;
    adopt(ctx, base, stream).await?;
    tracing::info!(
        target: "lastdbd::log_sync",
        database = %id,
        snapshot_seq = base.snapshot_seq,
        files = base.files,
        own_head = own.as_ref().map_or(0, |own| own.head.seq),
        unsent = own.as_ref().map_or(0, |own| own.unsent.len()),
        "a database behind the relay took the newest snapshot and kept its own stream"
    );
    let Some(own) = own else {
        return clear(host, id);
    };
    let through = own.head.seq;
    let rows: Vec<LogRow> = own
        .mine
        .into_iter()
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
            .map_err(|error| format!("a member's proposal rows could not be kept: {error}"))?;
    }
    write_mark(host, id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(home, id, KEPT));
    finish(ctx, client, through).await
}

/// Step 5, and the end of the catch-up: the store holds what every entry this device signed
/// wrote, through `through`, and the mark goes. A start calls it before the node serves, and a
/// turn of a running node calls it for a mark that says `applying`.
///
/// A start does not serve the database before this ends while the relay answers: a write
/// that this device made and the relay holds is in the store when the first request reads
/// it. On `Err` the mark stays and the node serves the store as it is: the relay could not be
/// reached, or it refused the read, or an entry of this device waits for one the relay does
/// not hold. `/api/status` then says `applying`, the cause and whether the relay was reached
/// ([`waits`]), and the next turn that reaches the relay reads on. An error that says the
/// store is behind again is the caller's to act on.
pub(super) async fn finish(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), String> {
    match read_back(ctx, client, through).await {
        Ok(()) => clear(ctx.host, &ctx.database_id),
        Err(error) => {
            if !behind(&error) {
                waits(ctx.host, &ctx.database_id, through, &error);
            }
            Err(error)
        }
    }
}

/// [`apply_own`], again while it says the relay holds more of this device's entries and each
/// pass applied some. One pass reads every entry the relay holds; one that cites an entry of
/// another stream waits for a later pass. A pass that applied none ends it: the next turn reads on.
async fn read_back(ctx: &Ctx<'_>, client: &RelayClient, through: u64) -> Result<(), String> {
    let mut before = None;
    loop {
        let Some((held, relay)) = apply_own(ctx, client, through).await? else {
            return Ok(());
        };
        if before.is_some_and(|before| held <= before) {
            return Err(format!(
                "this device's own entries are applied through {held} and the relay holds them \
                 through {relay}; the next turn reads on"
            ));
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
) -> Result<Option<(u64, u64)>, String> {
    let streams = match ctx.grants {
        GrantSource::StoreRows => incoming::run_shared(ctx, client, true).await?.1,
        GrantSource::OwnerOnly => {
            let streams = client.streams(&ctx.database_id, &ctx.node_hex).await?;
            incoming::run(ctx, client, &streams, true).await?;
            streams
        }
    };
    let relay = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    let held = ctx.own_head().await?;
    if held.as_ref().is_some_and(|head| head.frozen) {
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
}

/// Step 3: the snapshot is installed and the own stream is kept, and the store that is open is
/// the old one. Mark the move as begun: the start closes every store and opens them again
/// before it serves, and that open moves the files in (`crate::snapshot_move`). A move that
/// cannot begin goes back to `behind`, and the node serves the store it has.
pub(super) fn hand_over(host: &Host, database_id: &str, place: &Place) -> Result<(), String> {
    let home = &host.home;
    let Err(error) = crate::snapshot_move::begin(&place.store) else {
        return Ok(());
    };
    let cause = format!("the move of the snapshot could not begin: {error}");
    let mark = Mark::Behind {
        cause: Some(cause.clone()),
        at_ms: now_ms(),
    };
    write_mark(host, database_id, &mark)?;
    let _ = manifest::remove_tree(&place.staging());
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    Err(cause)
}
