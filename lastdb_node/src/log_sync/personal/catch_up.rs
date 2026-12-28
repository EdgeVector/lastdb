//! A database that is behind what the relay kept catches up when the node starts.
//!
//! The owner's devices publish one snapshot of a database (`snapshot`), and the relay then
//! trims the entries it covers. A missing range must be covered by that writer's
//! signed snapshot position before replacement. It takes the newest snapshot in place of its store
//! and keeps its own stream: it is the same home and the same device, it signs on from its own
//! position, and the entries it has not sent are still queued, with the bytes and the numbers
//! they were signed with. It is the same for a device that fell behind, a new owner device and
//! a new member.
//!
//! Every database takes these steps, with this code: the personal database, a shared database
//! this node owns and one it received. The entry of the database in the table of the node
//! gives the folder of its store ([`Place`]) and its key source (`SyncDatabase::of`).
//!
//! The store is replaced only while no store is open on it. [`start`] runs for each database
//! before the sockets open: it installs the snapshot beside the store, keeps the own stream,
//! and marks the move as begun. The start then closes every store and opens them again, in the
//! same process: the open moves the installed files in (`crate::snapshot_move`), and a second
//! pass of [`start`] adopts them. A turn of a running node that finds the database behind leaves a mark and asks for a
//! soft restart at once ([`note_behind`]): the node stops cleanly and starts again in place,
//! and that start catches the database up.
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
//! 3. Mark the move as begun. The start opens the stores again, and the open moves the marker,
//!    `records` and `blobs` of the installed files into the store's folder first.
//! 4. Adopt: the store takes an author stream of its own, must hold exactly the snapshot's
//!    positions, and holds the kept stream again (`adopt_restored_snapshot`). Then the mark
//!    says `applying`.
//! 5. Read this device's own entries after the snapshot's position from the relay, as the
//!    entries of any stream, and apply the unsent entries from the spool the same way. Then the
//!    mark goes. The normal sender sends the spool in the next turn.
//!    The start does not serve the database before this ends while the relay answers. When
//!    the relay cannot be reached the node serves the store as it is, `/api/v2/status` says so,
//!    and a turn reads on (`replace::finish`).
//!
//! A stop at any point leaves the mark, and the next start goes on: from `behind` it starts
//! again; from `replacing` it adopts when the move began (the open finished the move), and
//! starts again when it did not (the store is the old one, and it is the truth); from
//! `applying` it reads on. An unsent entry is in the old store or beside the mark until the
//! restored store holds it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest as manifest;
use super::snapshot_restore::install_verified;
use super::{incoming, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, BEHIND_THE_TRIM};

mod join;
mod keep;
mod mark;
mod replace;
mod rollback;
pub(in crate::log_sync) use join::{
    abandon as abandon_join, keep_unfinished, prepare as prepare_join, Asked,
};
use keep::keep;
pub(super) use mark::{has_mark, is_replacing, replacing_creation};
use mark::{now_ms, read_mark, show, write_mark, Mark};
pub(super) use replace::pull_tail;
use replace::{adopt_and_apply, finish, hand_over};

/// How long a start waits for one answer of the relay while it asks whether a database is
/// behind (`incoming::reads_behind`).
const ASK: Duration = Duration::from_secs(5);
/// How long a running node waits before it restarts again for a database that a start could
/// not catch up.
const RETRY: Duration = Duration::from_secs(600);
/// What the mark says when a start ended without a cause of its own.
const UNFINISHED: &str = "the start did not finish the catch-up of this database";

/// Where the store of a database lives on this node: the folder of its entry in the table.
pub(super) struct Place {
    /// The folder of the store.
    pub(super) store: PathBuf,
}

impl Place {
    /// The folder the snapshot is installed in, beside the store.
    fn staging(&self) -> PathBuf {
        crate::snapshot_move::staging_of(&self.store)
    }
}

/// True when `error`, of a turn of a database, is a read behind what the relay kept.
pub(in crate::log_sync) fn behind(error: &str) -> bool {
    error.contains(BEHIND_THE_TRIM)
}

/// A turn of a running node read behind what the relay kept. It leaves the mark and asks for a
/// soft restart: the start catches the database up. A mark that a start left with a cause asks
/// again only once [`RETRY`] passed; the turn that calls this reached the relay, so the cause
/// can have changed.
pub(super) fn note_behind(host: &Host, database_id: &str) {
    let restart = match read_mark(&host.home, database_id) {
        Ok(None) => {
            let mark = Mark::Behind {
                cause: None,
                at_ms: now_ms(),
            };
            write_mark(host, database_id, &mark).is_ok()
        }
        Ok(Some(Mark::Behind { cause, at_ms })) => {
            cause.is_none() || now_ms().saturating_sub(at_ms) >= retry_ms()
        }
        _ => false,
    };
    #[cfg(not(feature = "embedded"))]
    if restart && crate::soft_restart::request() {
        tracing::info!(target: "lastdbd::log_sync", %database_id, "a database is behind what the relay kept; the node restarts in place");
    }
    #[cfg(feature = "embedded")]
    if restart {
        crate::in_process::request(&host.home);
        tracing::info!(target: "lastdbd::log_sync", %database_id, "a database is behind what the relay kept; the node catches up in process");
    }
}

fn retry_ms() -> u64 {
    u64::try_from(RETRY.as_millis()).unwrap_or(u64::MAX)
}

/// The owner erased what the relay held of the database (`database.reset`, for a copied
/// home): nothing on the relay is ahead of this store any more, so a `behind` mark has nothing
/// to catch up to and goes. A mark in `replacing` or `applying` stays: those steps already
/// changed the store, and only their own end clears them.
pub(super) fn forget_behind_after_reset(host: &Host, database_id: &str) -> Result<(), String> {
    if matches!(
        read_mark(&host.home, database_id)?,
        Some(Mark::Behind { .. })
    ) {
        mark::clear(host, database_id)?;
    }
    Ok(())
}

/// A start ended for this database. A mark that still says `behind` with no cause gets one, so
/// a running node does not restart for it again at once.
pub(super) fn settle(host: &Host, database_id: &str) {
    if let Ok(Some(Mark::Behind { cause: None, .. })) = read_mark(&host.home, database_id) {
        let mark = Mark::Behind {
            cause: Some(UNFINISHED.to_owned()),
            at_ms: now_ms(),
        };
        let _ = write_mark(host, database_id, &mark);
    }
}

/// What a turn of a running node does about the mark of its database. `Ok(true)`: there is
/// none, and the turn runs. `Ok(false)`: the restored store read on and applied its own
/// entries, which was this turn. `Err`: the database waits for the next start.
pub(super) async fn in_turn(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let (host, id) = (ctx.host, ctx.database_id.as_str());
    match read_mark(&host.home, id)? {
        None => Ok(true),
        // With `behind` the turn runs: it reads behind again, sends nothing, and `note_behind`
        // decides whether the node restarts for it.
        Some(mark @ Mark::Behind { .. }) => {
            show(host, id, &mark);
            Ok(true)
        }
        Some(Mark::Applying { through }) => match finish(ctx, client, through).await {
            Ok(()) => Ok(false),
            Err(error) if behind(error.as_ref()) => {
                // Keep the own replay boundary until adoption succeeds. A failed
                // replacement refreshes this marker to bound restart frequency.
                if mark::age(&host.home, id).is_some_and(|age| age >= RETRY) {
                    #[cfg(not(feature = "embedded"))]
                    crate::soft_restart::request();
                    #[cfg(feature = "embedded")]
                    crate::in_process::request(&host.home);
                }
                Err(error.into())
            }
            Err(error) => Err(error.into()),
        },
        Some(mark @ Mark::Replacing { .. }) => {
            // A start stopped while it replaced the store. The next start goes on.
            show(host, id, &mark);
            if mark::age(&host.home, id).is_some_and(|age| age >= RETRY) {
                #[cfg(not(feature = "embedded"))]
                crate::soft_restart::request();
                #[cfg(feature = "embedded")]
                crate::in_process::request(&host.home);
            }
            Err(format!(
                "{BEHIND_THE_TRIM}: this database catches up when the node starts"
            ))
        }
    }
}

/// Catch up under the database turn lock before serving. After a timeout,
/// only previously marked databases are probed. On failure keep the old store.
pub(super) async fn start(
    host: &Host,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
    place: &Place,
    ask: &mut bool,
) -> Result<(), String> {
    let home = &host.home;
    let id = target.database_id.clone();
    let ctx = Ctx { host, target };
    // A staged layout marker means the move never began. The old store is authoritative.
    let found = match read_mark(home, &id)? {
        Some(Mark::Replacing { own, .. })
            if place
                .staging()
                .join(fold_db::storage::disk_pack::LAYOUT_FILE)
                .exists() =>
        {
            // The old store can itself be partway through replaying its own
            // writes. Resume that replay before deciding whether it is current.
            let prior = match own {
                Some(own) => Mark::Applying {
                    through: own.head.seq,
                },
                None => Mark::Behind {
                    cause: None,
                    at_ms: now_ms(),
                },
            };
            write_mark(host, &id, &prior)?;
            Some(prior)
        }
        found => found,
    };
    // A mark that an earlier run of the node left is in `/api/v2/status` from here on.
    if let Some(mark) = &found {
        show(host, &id, mark);
    }
    let limit = found.is_none().then_some(ASK);
    let applying = match found {
        Some(Mark::Applying { through }) => match finish(&ctx, client, through).await {
            // A newer snapshot passed this store too. Its own stream is whole in it.
            Err(error) if behind(&error.message) => Some(through),
            done => return done.map_err(String::from),
        },
        // Preserve the kept stream and restart guard until adoption succeeds.
        Some(Mark::Replacing {
            own,
            base: Some(base),
            ..
        }) => {
            if let Err(error) = adopt_and_apply(&ctx, client, &base, own).await {
                if matches!(read_mark(home, &id), Ok(Some(Mark::Replacing { .. }))) {
                    mark::replacing_failed(host, &id, &error);
                }
                return Err(error.into());
            }
            return Ok(());
        }
        Some(Mark::Replacing { base: None, .. }) => {
            let error = crate::log_sync::relay::CallError::text(
                "the catch-up mark lacks the installed snapshot metadata",
            );
            mark::replacing_failed(host, &id, &error);
            return Err(error.into());
        }
        None if !*ask => return Ok(()),
        _ => None,
    };
    let gap = match incoming::reads_behind(&ctx, client, limit, applying.is_some()).await {
        Ok(incoming::Probe::Behind(gap)) => gap,
        Ok(incoming::Probe::Current) => {
            if applying.is_none() && matches!(found, Some(Mark::Behind { .. })) {
                mark::clear(host, &id)?;
            }
            return Ok(());
        }
        Ok(incoming::Probe::TimedOut) => {
            *ask = false;
            return Ok(());
        }
        Err(error) => {
            if limit.is_none() {
                write_mark(host, &id, &pending(applying, error.clone()))?;
                return Err(error);
            }
            tracing::warn!(target: "lastdbd::log_sync", database = %id, %error, "could not check for missing logs");
            return Ok(());
        }
    };
    // Preserve the own replay boundary on every unsuccessful attempt.
    write_mark(host, &id, &pending(applying, UNFINISHED.to_owned()))?;
    if let Err(cause) = prepare(&ctx, client, place, gap).await {
        write_mark(host, &id, &pending(applying, cause.clone()))?;
        return Err(cause);
    }
    hand_over(host, &id, place, applying)
}

fn pending(applying: Option<u64>, cause: String) -> Mark {
    match applying {
        Some(through) => Mark::Applying { through },
        None => Mark::Behind {
            cause: Some(cause),
            at_ms: now_ms(),
        },
    }
}

/// Steps 1 and 2: install the newest snapshot beside the store, and keep the own stream. Then
/// the mark says `replacing`.
async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    place: &Place,
    gap: incoming::Gap,
) -> Result<(), String> {
    let id = ctx.database_id.as_str();
    let staged = place.staging();
    manifest::remove_tree(&staged)
        .map_err(|error| format!("remove an earlier restore of this database: {error}"))?;
    let stream = SnapshotStream::from_ctx(ctx);
    let (streams, verified) = gap.lookup(&stream, client).await?;
    let base = install_verified(&staged, &stream, client, verified, None).await?;
    rollback::refuse_rollback(ctx, &base).await?;
    let relay = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex));
    let own = keep(ctx, relay).await?;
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
    let mark = Mark::Replacing {
        own,
        base: Some(Box::new(base)),
        creation: None,
    };
    write_mark(ctx.host, id, &mark)
}
