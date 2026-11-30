//! Steps 3 to 5 of the catch-up: the installed snapshot takes the place of the store, the
//! store is adopted with the kept stream, and the own entries it lacks are applied.
//!
//! The store of a shared database closes, moves and opens under the booted host. The personal
//! store is the host's own, so it moves while no host is up: the start that installed the
//! snapshot hands over ([`hand_over`]), the node restarts in place, and the next start moves
//! the files in before it boots ([`move_in`]) and adopts them after.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::storage::disk_pack::{CAS_DIR, NODE_MARKER, RUN_DIR};
use mutation_log::entry_hash;

use super::super::database::GrantSource;
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::{adopt, SnapshotBase};
use super::super::snapshot_state::file_of;
use super::super::{cited, incoming, Ctx, SyncDatabase};
use super::mark::{clear, now_ms, write_mark, Mark, Own, KEPT};
use super::Place;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;
use crate::registered_share;

/// Signed-log rows staged in one commit.
const ROWS: usize = 500;
/// The folder of the personal store's installed snapshot, beside `data`.
const PERSONAL_STAGING: &str = "data.restore";
/// The file in that folder that says the move into `data` began.
const MOVING: &str = "moving";

/// Step 3 for a shared database: put the installed snapshot in the place of the store, then
/// adopt and apply ([`adopt_and_apply`]).
pub(super) async fn replace(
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
        Place::Personal => return hand_over(home, &id, &staged),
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
        Place::Member(share) => SyncDatabase::member(host, share, store, birth)?,
        Place::Owned | Place::Personal => SyncDatabase::owned(host, &id, store, birth)?,
    };
    let ctx = Ctx {
        host,
        target: Arc::new(target),
    };
    adopt_and_apply(&ctx, client, base, own).await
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

/// The directory the snapshot is installed in, beside the store.
pub(super) fn staging(host: &Host, database_id: &str, place: Place<'_>) -> Result<PathBuf, String> {
    match place {
        Place::Personal => Ok(host.home.join(PERSONAL_STAGING)),
        Place::Owned => Ok(
            crate::host::owned::Tables::data_dir(&host.home, database_id)
                .with_file_name("data.restore"),
        ),
        Place::Member(share) => registered_share::replica_staging(&host.home, &share.id)
            .map_err(|error| format!("the replica of this database is not available: {error}")),
    }
}

/// Step 3 for the personal store, first half: the snapshot is installed and the own stream is
/// kept, and the host that is up holds the store. Mark the move as begun and ask for the
/// restart in place; the next start moves the files in before it boots. A node that cannot
/// restart itself goes back to `behind` and serves the store it has: it must not serve on
/// while a kept copy of its stream waits, or a later write would be left out of the copy.
fn hand_over(home: &Path, database_id: &str, staged: &Path) -> Result<(), String> {
    std::fs::write(staged.join(MOVING), b"1")
        .and_then(|()| std::fs::File::open(staged)?.sync_all())
        .map_err(|error| format!("the move of the personal store could not begin: {error}"))?;
    if crate::soft_restart::request() {
        return Ok(());
    }
    let cause = "the node cannot restart itself now to move the snapshot in".to_owned();
    let _ = manifest::remove_tree(staged);
    let mark = Mark::Behind {
        cause: Some(cause.clone()),
        at_ms: now_ms(),
    };
    write_mark(home, database_id, &mark)?;
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    Err(cause)
}

/// Step 3 for the personal store, second half, before the host boots: when a start marked the
/// move as begun, move the marker, `disk-run` and `disk-cas` of the installed snapshot into
/// `data`. Everything else in `data` stays. A stop at any point leaves the mark of the move,
/// and the next start goes on: a piece that is moved is no longer in the staging folder.
pub(crate) fn move_in(home: &Path) -> Result<(), String> {
    let (staged, data) = (home.join(PERSONAL_STAGING), home.join("data"));
    if !staged.join(MOVING).is_file() {
        return Ok(());
    }
    let failed = |error: std::io::Error| {
        format!("the personal store's snapshot could not be moved in: {error}")
    };
    let old = |piece: &str| data.join(format!("{piece}.old"));
    for piece in [NODE_MARKER, RUN_DIR, CAS_DIR] {
        let from = staged.join(piece);
        if from.symlink_metadata().is_err() {
            continue;
        }
        remove(&old(piece)).map_err(failed)?;
        match std::fs::rename(data.join(piece), old(piece)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(failed(error))
            }
            _ => {}
        }
        std::fs::rename(&from, data.join(piece)).map_err(failed)?;
    }
    std::fs::File::open(&data)
        .and_then(|folder| folder.sync_all())
        .map_err(failed)?;
    for piece in [NODE_MARKER, RUN_DIR, CAS_DIR] {
        remove(&old(piece)).map_err(failed)?;
    }
    manifest::remove_tree(&staged).map_err(failed)
}

/// Remove a file or a folder. Nothing there is not an error.
fn remove(path: &Path) -> std::io::Result<()> {
    match path.symlink_metadata() {
        Ok(held) if held.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(_) => Ok(()),
    }
}
