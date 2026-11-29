//! A shared database's store restored from the owner's snapshot.
//!
//! The owner's devices publish one snapshot of a shared database (`snapshot`), and the relay
//! then drops every entry it covers. A device that reads a stream from below what the relay kept
//! (`log.read` answers 410) restores instead: it installs the newest snapshot, as a new device
//! of the personal database does, and reads on from the snapshot's positions in the next turn.
//! It is the same for a new owner device, a new member, and a device that fell behind.
//!
//! The snapshot is the owner's store. A member's replica holds the same rows as an owner
//! device's store (`cited`); the inbox and every decision come with it, sealed as they were. A
//! member keeps no row of its own until it proposes.
//!
//! The snapshot names a stream at the position the owner's store had read. A device that has
//! signed entries on its own stream would continue that stream from the snapshot's position, not
//! from its own, so it does not restore in place; it opens the database on a new home.
//!
//! The steps, so that a stop at any point leaves the old store or a restored one:
//!
//! 1. Install the snapshot's files beside the store (`<store>.restore`), checked against the
//!    signed `snapshot` entry and its manifest.
//! 2. Mark the restore (`restore-pending`) beside the sync state.
//! 3. Close the store, move its files aside, move the installed files in, and open it again.
//! 4. Adopt: the store takes its own author stream and must hold exactly the snapshot's
//!    positions. Then the mark goes.
//!
//! A turn that finds the mark restores again before anything else.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use mutation_log::entry_hash;

use super::snapshot_entry::SnapshotStream;
use super::snapshot_manifest as manifest;
use super::snapshot_restore::{adopt, install_database_snapshot};
use super::snapshot_state::file_of;
use super::{cited, Ctx, SyncDatabase};
use crate::host::Host;
use crate::log_sync::relay::{RelayClient, BEHIND_THE_TRIM};
use crate::profile::private_fs as disk;
use crate::registered_share::{self, RegisteredShare};

/// The mark that a restore began to replace the store and has not adopted the snapshot yet.
const PENDING: &str = "restore-pending";

/// Where the store of a shared database lives on this node.
#[derive(Clone, Copy)]
pub(super) enum Place<'a> {
    /// A shared database this node owns.
    Owned,
    /// A shared database this node received: its replica.
    Member(&'a RegisteredShare),
}

/// True when `error`, of a turn of a shared database, is a read behind what the relay kept.
pub(super) fn behind(error: &str) -> bool {
    error.contains(BEHIND_THE_TRIM)
}

/// True when a restore of `database_id` in `home` began to replace the store and did not end.
pub(super) fn pending(home: &Path, database_id: &str) -> bool {
    disk::read_limited(&file_of(home, database_id, PENDING), 16)
        .ok()
        .flatten()
        .is_some()
}

/// Replace the store of `target` with the newest snapshot of the database on the relay, and
/// adopt it. The caller holds the turn lock of the database. The next turn reads on from the
/// snapshot's positions.
pub(super) async fn restore(
    host: &Arc<Host>,
    client: &RelayClient,
    target: Arc<SyncDatabase>,
    place: Place<'_>,
) -> Result<(), String> {
    let home = &host.home;
    let id = target.database_id.clone();
    let ctx = Ctx { host, target };
    if !pending(home, &id) {
        own_stream_empty(&ctx).await?;
    }
    let staged = staging(host, &id, place)?;
    manifest::remove_tree(&staged)
        .map_err(|error| format!("remove an earlier restore of this database: {error}"))?;
    let streams = client.streams(&id, &ctx.publisher_hex).await?;
    let Some(base) =
        install_database_snapshot(&staged, &SnapshotStream::from_ctx(&ctx), client, &streams)
            .await?
    else {
        return Err(format!(
            "{BEHIND_THE_TRIM}: the relay holds no snapshot of this shared database"
        ));
    };
    disk::write_private(&file_of(home, &id, PENDING), b"1")
        .map_err(|_| "cannot record that a restore of this database began".to_owned())?;
    let birth = ctx.birth_entry.clone();
    // The old store closes now: nothing of this turn reads it again.
    drop(ctx);
    let store = match place {
        Place::Owned => {
            host.owned
                .replace_store(home, &host.keypair, &id, &staged)
                .await?
        }
        Place::Member(share) => registered_share::replace_replica(host, &share.id, &staged)
            .await
            .map_err(|error| format!("the restored replica could not be opened: {error}"))?,
    };
    let held = cited::birth(&store).await?;
    let same = match &held {
        Some(entry) => entry_hash(entry).ok() == entry_hash(&birth).ok(),
        None => false,
    };
    if !same {
        return Err("the snapshot of this shared database holds another birth".into());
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
    adopt(&ctx, &base).await?;
    let _ = disk::remove_private(&file_of(home, &id, PENDING));
    tracing::info!(
        target: "lastdbd::log_sync",
        database = %id,
        snapshot_seq = base.snapshot_seq,
        files = base.files,
        "a shared database was restored from the owner's snapshot"
    );
    Ok(())
}

/// Refuse to restore a store whose device signed entries of its own on the database: the
/// snapshot would not continue that device's stream.
async fn own_stream_empty(ctx: &Ctx<'_>) -> Result<(), String> {
    let spool = ctx.runtime.accepted_status();
    if spool.head > 0 || ctx.own_head().await?.is_some() {
        return Err(format!(
            "{BEHIND_THE_TRIM}: this device signed entries on this shared database, so it cannot \
             take the owner's snapshot in place; open the database on a new home"
        ));
    }
    Ok(())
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
