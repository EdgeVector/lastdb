//! Steps 3 to 5 of the catch-up: the move of the installed snapshot is marked as begun and the
//! node restarts in place ([`hand_over`]); the open of the store moves the files in
//! (`crate::snapshot_move`); then the store is adopted with the kept stream, and the own
//! entries it lacks are applied.

use std::path::Path;
use std::time::{Duration, Instant};

use fold_db::fold_db_core::mutation_manager::LogRow;
use mutation_log::entry_hash;

use super::super::database::GrantSource;
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::{adopt, SnapshotBase};
use super::super::snapshot_state::file_of;
use super::super::{cited, incoming, Ctx};
use super::mark::{clear, now_ms, say, write_mark, Mark, Own, KEPT};
use super::Place;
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
    let (home, id) = (&ctx.host.home, ctx.database_id.as_str());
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
        return clear(home, id);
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
    write_mark(home, id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(home, id, KEPT));
    apply_own(ctx, client, through).await?;
    clear(home, id)
}

/// Step 5: read this device's own entries that the relay holds after the store's position, as
/// the entries of any stream, then apply the entries its spool holds, through `through`.
pub(super) async fn apply_own(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    through: u64,
) -> Result<(), String> {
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
        return Ok(());
    }
    let held = held.map_or(0, |head| head.seq);
    if held < relay.min(through) {
        return Err(format!(
            "this device's own entries are applied through {held} and the relay holds them \
             through {relay}; the next turn reads on"
        ));
    }
    incoming::apply_spooled(ctx, client, through).await
}

/// Step 3: the snapshot is installed and the own stream is kept, and the store that is open is
/// the old one. Mark the move as begun and ask for the restart in place: the next start moves
/// the files in before it opens the store. A node that cannot restart itself now goes back to
/// `behind` and serves the store it has: it must not serve on while a kept copy of its stream
/// waits, or a later write would be left out of the copy.
pub(super) fn hand_over(home: &Path, database_id: &str, place: &Place) -> Result<(), String> {
    let cause = match crate::snapshot_move::begin(&place.store) {
        Ok(()) if crate::soft_restart::request() => return Ok(()),
        Ok(()) => "the node cannot restart itself now to move the snapshot in".to_owned(),
        Err(error) => format!("the move of the snapshot could not begin: {error}"),
    };
    let mark = Mark::Behind {
        cause: Some(cause.clone()),
        at_ms: now_ms(),
    };
    write_mark(home, database_id, &mark)?;
    let _ = manifest::remove_tree(&place.staging());
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    Err(cause)
}
