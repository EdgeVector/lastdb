//! A database that is behind what the relay kept catches up when the node starts.
//!
//! The owner's devices publish one snapshot of a database (`snapshot`), and the relay then
//! drops every entry it covers. A device that reads a stream from below what the relay kept
//! (`log.read` answers 410) cannot read on. It takes the newest snapshot in place of its store
//! and keeps its own stream: it is the same home and the same device, it signs on from its own
//! position, and the entries it has not sent are still queued, with the bytes and the numbers
//! they were signed with. It is the same for a device that fell behind, a new owner device and
//! a new member. The design is `docs/designs/catch-up-at-startup.md`.
//!
//! The store is replaced only while the node does not serve: [`start`] runs for each database
//! before the sockets open. A turn of a running node that finds the database behind leaves a
//! mark and asks for a soft restart at once ([`note_behind`], `crate::soft_restart`): the node
//! stops cleanly and starts again in place, and that start catches the database up.
//!
//! A start that cannot catch a database up leaves the cause and the time in the mark, and the
//! node serves the store it has. A running node asks for no further restart for that mark
//! until [`RETRY`] passed and a turn reached the relay and read behind again. The mark is the
//! only state.
//!
//! The steps of [`start`], for a database with a mark or one that the relay says is behind:
//!
//! 1. Install the snapshot's files beside the store (`<store>.restore`), checked against the
//!    signed `snapshot` entry and its manifest. A failure here records its cause in the mark,
//!    and the node serves the store it has.
//! 2. Keep this device's own stream beside the mark: the newest entry it signed, the position
//!    the relay confirmed, each unsent entry with its sealed file, and a member's rows of its
//!    own proposals. Then the mark says `replacing`.
//! 3. Close the store, move its files aside, move the installed files in, and open the store.
//! 4. Adopt: the store takes an author stream of its own, must hold exactly the snapshot's
//!    positions, and holds the kept stream again (`adopt_restored_snapshot`). Then the mark
//!    says `applying`.
//! 5. Read this device's own entries after the snapshot's position from the relay, as the
//!    entries of any stream, and apply the unsent entries from the spool the same way. Then the
//!    mark goes. The normal sender sends the spool in the next turn.
//!
//! A stop at any point leaves the mark, and the next start goes on: from `behind` it starts
//! again, from `replacing` it installs the snapshot again and adopts with the kept stream, and
//! from `applying` it reads on. An unsent entry is in the old store or beside the mark until
//! the restored store holds it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fold_db::fold_db_core::mutation_manager::LogRow;
use mutation_log::entry_hash;

use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest as manifest;
use super::snapshot_restore::{adopt, install_database_snapshot, SnapshotBase};
use super::snapshot_state::file_of;
use super::{cited, incoming, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, BEHIND_THE_TRIM};
use crate::registered_share::{self, RegisteredShare};

mod keep;
mod mark;
use keep::keep;
use mark::{clear, now_ms, read_mark, write_mark, Mark, Own, KEPT};

/// How long a start waits for the relay to say whether a database is behind.
const ASK: Duration = Duration::from_secs(5);
/// Signed-log rows staged in one commit.
const ROWS: usize = 500;
/// How long a running node waits before it restarts again for a database that a start could
/// not catch up.
const RETRY: Duration = Duration::from_secs(600);
/// What the mark says when a start ended without a cause of its own.
const UNFINISHED: &str = "the start did not finish the catch-up of this database";

/// Where the store of a shared database lives on this node.
#[derive(Clone, Copy)]
pub(super) enum Place<'a> {
    /// A shared database this node owns.
    Owned,
    /// A shared database this node received: its replica.
    Member(&'a RegisteredShare),
}

/// True when `error`, of a turn of a database, is a read behind what the relay kept.
pub(super) fn behind(error: &str) -> bool {
    error.contains(BEHIND_THE_TRIM)
}

/// A turn of a running node read behind what the relay kept. It leaves the mark and asks for a
/// soft restart: the start catches the database up. A mark that a start left with a cause asks
/// again only once [`RETRY`] passed; the turn that calls this reached the relay, so the cause
/// can have changed.
pub(super) fn note_behind(home: &Path, database_id: &str) {
    let restart = match read_mark(home, database_id) {
        Ok(None) => {
            let mark = Mark::Behind {
                cause: None,
                at_ms: now_ms(),
            };
            write_mark(home, database_id, &mark).is_ok()
        }
        Ok(Some(Mark::Behind { cause, at_ms })) => {
            cause.is_none() || now_ms().saturating_sub(at_ms) >= retry_ms()
        }
        _ => false,
    };
    if restart && crate::soft_restart::request() {
        tracing::info!(target: "lastdbd::log_sync", %database_id, "a database is behind what the relay kept; the node restarts in place");
    }
}

fn retry_ms() -> u64 {
    u64::try_from(RETRY.as_millis()).unwrap_or(u64::MAX)
}

/// A start ended for this database. A mark that still says `behind` with no cause gets one, so
/// a running node does not restart for it again at once.
pub(super) fn settle(home: &Path, database_id: &str) {
    if let Ok(Some(Mark::Behind { cause: None, .. })) = read_mark(home, database_id) {
        let mark = Mark::Behind {
            cause: Some(UNFINISHED.to_owned()),
            at_ms: now_ms(),
        };
        let _ = write_mark(home, database_id, &mark);
    }
}

/// What a turn of a running node does about the mark of its database. `Ok(true)`: there is
/// none, and the turn runs. `Ok(false)`: the restored store read on and applied its own
/// entries, which was this turn. `Err`: the database waits for the next start.
pub(super) async fn in_turn(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let (home, id) = (&ctx.host.home, ctx.database_id.as_str());
    match read_mark(home, id)? {
        // With `behind` the turn runs: it reads behind again, sends nothing, and `note_behind`
        // decides whether the node restarts for it.
        None | Some(Mark::Behind { .. }) => Ok(true),
        Some(Mark::Applying { through }) => match apply_own(ctx, client, through).await {
            Ok(()) => clear(home, id).map(|()| false),
            Err(error) if behind(&error) => {
                // A newer snapshot passed this store too. Its own stream is whole in it, so
                // the next start keeps it again.
                let mark = Mark::Behind {
                    cause: None,
                    at_ms: now_ms(),
                };
                write_mark(home, id, &mark)?;
                crate::soft_restart::request();
                Err(error)
            }
            Err(error) => Err(error),
        },
        Some(Mark::Replacing { .. }) => {
            // A start stopped while it replaced the store. The next start goes on.
            if mark::age(home, id).is_some_and(|age| age >= RETRY) {
                crate::soft_restart::request();
            }
            Err(format!(
                "{BEHIND_THE_TRIM}: this database catches up when the node starts"
            ))
        }
    }
}

/// The startup step of one database: catch it up when it has a mark, or when the relay says it
/// is behind. `ask` is false once the relay did not answer in time, and then only a mark
/// starts a catch-up. The caller holds the turn lock of the database, and the node does not
/// serve yet. On `Err` the node serves the store it has.
pub(super) async fn start(
    host: &Arc<Host>,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
    place: Place<'_>,
    ask: &mut bool,
) -> Result<(), String> {
    let home = &host.home;
    let id = target.database_id.clone();
    let ctx = Ctx { host, target };
    let found = read_mark(home, &id)?;
    if let Some(Mark::Behind { .. }) = &found {
        // A start that stops before it ends leaves a cause, so the running node does not
        // restart for this mark again at once.
        let mark = Mark::Behind {
            cause: Some(UNFINISHED.to_owned()),
            at_ms: now_ms(),
        };
        write_mark(home, &id, &mark)?;
    } else if let Some(Mark::Replacing { .. }) = &found {
        // This try starts now: a running node waits `RETRY` from here before it asks again.
        mark::touch(home, &id)?;
    }
    let kept = match found {
        Some(Mark::Applying { through }) => match apply_own(&ctx, client, through).await {
            Err(error) if behind(&error) => None,
            done => return done.and_then(|()| clear(home, &id)),
        },
        Some(Mark::Replacing { own }) => Some(own),
        Some(Mark::Behind { .. }) => None,
        None => {
            if !*ask {
                return Ok(());
            }
            match tokio::time::timeout(ASK, incoming::reads_behind(&ctx, client)).await {
                Ok(Ok(true)) => None,
                Ok(_) => return Ok(()),
                Err(_) => {
                    *ask = false;
                    return Ok(());
                }
            }
        }
    };
    let replacing = kept.is_some();
    let (base, own) = match prepare(&ctx, client, place, kept).await {
        Ok(prepared) => prepared,
        Err(cause) => {
            if !replacing {
                // The store is the one the node had. It serves it, and the mark says why.
                let mark = Mark::Behind {
                    cause: Some(cause.clone()),
                    at_ms: now_ms(),
                };
                write_mark(home, &id, &mark)?;
            }
            return Err(cause);
        }
    };
    replace(host, client, ctx, place, &base, own).await
}

/// Steps 1 and 2: install the newest snapshot beside the store, and keep the own stream.
/// `kept` is the stream an earlier start kept.
async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    place: Place<'_>,
    kept: Option<Option<Own>>,
) -> Result<(SnapshotBase, Option<Own>), String> {
    let (home, id) = (&ctx.host.home, ctx.database_id.as_str());
    let staged = staging(ctx.host, id, place)?;
    manifest::remove_tree(&staged)
        .map_err(|error| format!("remove an earlier restore of this database: {error}"))?;
    let mut streams = client.streams(id, &ctx.publisher_hex).await?;
    let Some(base) =
        install_database_snapshot(&staged, &SnapshotStream::from_ctx(ctx), client, &streams)
            .await?
    else {
        return Err(format!(
            "{BEHIND_THE_TRIM}: the relay holds no snapshot of this database"
        ));
    };
    let own = if let Some(own) = kept {
        own
    } else {
        if ctx.node_hex != ctx.publisher_hex {
            streams.extend(client.streams(id, &ctx.node_hex).await?);
        }
        let relay = streams
            .iter()
            .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex));
        let own = keep(ctx, relay).await?;
        write_mark(home, id, &Mark::Replacing { own: own.clone() })?;
        own
    };
    if let Some(own) = &own {
        let covered = base.through_of(&ctx.own_stream).unwrap_or(0);
        if covered > own.head.seq {
            return Err(format!(
                "this device cannot continue its stream on this database: the snapshot holds \
                 its entries through {covered}, and the device signed them through {}",
                own.head.seq
            ));
        }
    }
    Ok((base, own))
}

/// Steps 3 to 5: put the installed snapshot in the place of the store, adopt it with the kept
/// stream, and apply the own entries it does not hold yet.
async fn replace(
    host: &Arc<Host>,
    client: &RelayClient,
    ctx: Ctx<'_>,
    place: Place<'_>,
    base: &SnapshotBase,
    own: Option<Own>,
) -> Result<(), String> {
    let home = &host.home;
    let id = ctx.database_id.clone();
    let staged = staging(host, &id, place)?;
    let birth = ctx.birth_entry.clone();
    // The old store closes now: nothing reads it again.
    drop(ctx);
    let store = match place {
        Place::Owned => {
            host.owned
                .install_store(home, &host.keypair, &id, &staged)
                .await?
        }
        Place::Member(share) => registered_share::install_replica(host, &share.id, &staged)
            .await
            .map_err(|error| format!("the restored replica could not be opened: {error}"))?,
    };
    let held = cited::birth(&store).await?;
    let same = match &held {
        Some(entry) => entry_hash(entry).ok() == entry_hash(&birth).ok(),
        None => false,
    };
    if !same {
        return Err("the snapshot of this database holds another birth".into());
    }
    // Opening the store made a new author for it. A device that joined the database by id has no
    // birth of its own to give that author, so it signs only once the birth is bound again, as
    // `owned_turn` binds it; without this its writes wait for the next turn (`birth_pending`).
    if let Place::Owned = place {
        let author = crate::database_author::owned(home, &id)
            .ok_or("the restored store does not sign its writes on this node")?;
        let hash = entry_hash(&birth).map_err(|error| error.to_string())?;
        author.bind_birth(hash, birth.header().lamport);
    }
    let target = match place {
        Place::Owned => SyncDatabase::owned(host, &id, store, birth)?,
        Place::Member(share) => SyncDatabase::member(host, share, store, birth)?,
    };
    let ctx = Ctx {
        host,
        target: Arc::new(target),
    };
    let stream = own
        .as_ref()
        .map(|own| own.stream(&file_of(home, &id, KEPT)))
        .transpose()?;
    adopt(&ctx, base, stream).await?;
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
        return clear(home, &id);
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
    write_mark(home, &id, &Mark::Applying { through })?;
    let _ = manifest::remove_tree(&file_of(home, &id, KEPT));
    apply_own(&ctx, client, through).await?;
    clear(home, &id)
}

/// Step 5: read this device's own entries that the relay holds after the store's position, as
/// the entries of any stream, then apply the entries its spool holds, through `through`.
async fn apply_own(ctx: &Ctx<'_>, client: &RelayClient, through: u64) -> Result<(), String> {
    let (_, streams) = incoming::run_shared(ctx, client, true).await?;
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

/// The directory the snapshot is installed in, beside the store.
fn staging(host: &Host, database_id: &str, place: Place<'_>) -> Result<PathBuf, String> {
    match place {
        Place::Owned => Ok(
            crate::host::owned::Tables::data_dir(&host.home, database_id)
                .with_file_name("data.restore"),
        ),
        Place::Member(share) => registered_share::replica_staging(&host.home, &share.id)
            .map_err(|error| format!("the replica of this database is not available: {error}")),
    }
}
