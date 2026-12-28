//! A database this node joins catches up before its store opens for the first time.
//!
//! A device that joins a database after the owner swept the relay cannot read the entries
//! the newest snapshot covers. With no store yet there is nothing to keep and nothing that
//! serves, so the snapshot is installed before the one open runs, and the node does not
//! restart: [`prepare`] learns the creation from the relay, installs the newest snapshot
//! beside the place of the store, writes the mark `replacing` and marks the move as begun.
//! The one open then moves the files in, and the startup step of the database adopts them
//! (`super::start`), as it does after any move. It is the same for an owner device that
//! joins by id and for a member that accepts a link: the caller gives the owner and the
//! folder.
//!
//! The store of a database opens only once this node learned its creation. While the relay
//! cannot be reached, or gives this node no creation it may read (the owner made no grant
//! yet), the database waits in the table of the node with the cause, and each turn asks
//! again ([`Asked::Waits`]). When the relay holds the creation and no snapshot, nothing is
//! written: the store opens empty and reads the streams from their first entries.

use std::path::Path;

use fold_db::storage::disk_pack::LAYOUT_FILE;
use mutation_log::DatabaseId;
use zeroize::Zeroizing;

use super::super::snapshot_entry::SnapshotStream;
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::install_database_snapshot;
use super::super::snapshot_state::file_of;
use super::super::{engine, member_creation};
use super::mark::{read_mark, waits, write_mark, Mark, MARK};
use crate::host::databases::Entry;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// What the relay said of a database that waits for its creation.
pub(in crate::log_sync) enum Asked {
    /// This node cannot learn the creation now, and why. The store stays closed.
    Waits(String),
    /// The creation is learned, or the store was opened before: the store opens. `snapshot`:
    /// the newest snapshot is installed beside the place of the store, the open moves it
    /// in, and the startup step of the database adopts it. `creation`: the verified creation
    /// learned from the relay when freshly fetched.
    Opens {
        snapshot: bool,
        creation: Option<Box<mutation_log::SignedEntry>>,
    },
}

/// The relay does not let this node read the database: the owner gave it no grant yet, or
/// the relay holds no creation of the database.
const NO_GRANT: &str = "waiting for a grant: the relay holds no creation of this database that \
                        this node may read";

/// Ask the relay for the creation of this waiting database, whose owner is `owner` (hex).
/// Install the newest snapshot beside the unopened store using its registered key source.
pub(in crate::log_sync) async fn prepare(
    host: &Host,
    client: &RelayClient,
    entry: &Entry,
    owner: &str,
) -> Result<Asked, String> {
    let database_id = entry.id.as_str();
    let store = &entry.folder;
    let lock = engine::turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    // A store that was opened before holds its creation or learns it in its turn. A mark with
    // no store: a join stopped after it installed the snapshot, and the startup step of
    // the database goes on from the mark.
    let marked = read_mark(&host.home, database_id)?.is_some();
    if marked || store.join(LAYOUT_FILE).exists() {
        return Ok(Asked::Opens {
            snapshot: marked,
            creation: None,
        });
    }
    let streams = match client.streams(database_id, owner).await {
        Err(error) if error.is_unborn_403() => return Ok(Asked::Waits(NO_GRANT.to_owned())),
        streams => streams?,
    };
    let Some((_, creation)) =
        member_creation::fetch(client, database_id, owner, &streams, &[]).await?
    else {
        return Ok(Asked::Waits(NO_GRANT.to_owned()));
    };
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let content_key = {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        Zeroizing::new(
            entry
                .keys
                .content_keys(&seed, database_id)?
                .encryption_key(),
        )
    };
    let device = mutation_log::SNAPSHOT_STREAM;
    let device_hex = device.to_hex();
    let stream = SnapshotStream {
        database_id,
        database,
        content_key: &content_key,
        node_hex: owner,
        signer: creation.header().signer,
        device,
        device_hex: &device_hex,
        creation_entry_id: creation.id(),
    };
    let staged = crate::snapshot_move::staging_of(store);
    let folders = |error: std::io::Error| format!("prepare the folders of this database: {error}");
    manifest::remove_tree(&staged).map_err(folders)?;
    if let Some(parent) = staged.parent() {
        std::fs::create_dir_all(parent).map_err(folders)?;
    }
    if let Some(parent) = file_of(&host.home, database_id, MARK).parent() {
        std::fs::create_dir_all(parent).map_err(folders)?;
    }
    let Some(base) = install_database_snapshot(&staged, &stream, client, &streams).await? else {
        return Ok(Asked::Opens {
            snapshot: false,
            creation: Some(Box::new(creation)),
        });
    };
    // The move is marked first: a stop before the mark leaves installed files that no mark
    // names, and the next join removes them.
    let marked = crate::snapshot_move::begin_before_first_open(store)
        .map_err(|error| format!("the move of the snapshot could not begin: {error}"))
        .and_then(|()| {
            let mark = Mark::Replacing {
                own: None,
                base: Some(Box::new(base)),
                creation: Some(Box::new(creation.clone())),
            };
            write_mark(host, database_id, &mark)
        });
    if let Err(error) = marked {
        abandon(host, database_id, store);
        return Err(error);
    }
    Ok(Asked::Opens {
        snapshot: true,
        creation: Some(Box::new(creation)),
    })
}

/// The first read of the joined database stopped at `cause` and its store stays: the mark says
/// `applying`, as after a snapshot. The next try, or the start of the node, reads on from it
/// before the database serves, and the status says that it is not complete.
pub(in crate::log_sync) fn keep_unfinished(
    host: &Host,
    database_id: &str,
    cause: &str,
) -> Result<(), String> {
    if read_mark(&host.home, database_id)?.is_none() {
        write_mark(host, database_id, &Mark::Applying { through: 0 })?;
        waits(
            host,
            database_id,
            0,
            &crate::log_sync::relay::CallError::text(cause),
        );
    }
    Ok(())
}

/// The join did not go on after [`prepare`] or adoption: remove the staged and moved-in
/// files so a later join starts from nothing. Keep the mark if the unadopted store folder
/// could not be removed so a restart still fails closed.
pub(in crate::log_sync) fn abandon(host: &Host, database_id: &str, store: &Path) {
    let _ = manifest::remove_tree(&crate::snapshot_move::staging_of(store));
    let removed = manifest::remove_tree(store);
    let gone = removed.is_ok() && matches!(store.join(LAYOUT_FILE).try_exists(), Ok(false));
    if gone {
        let _ = std::fs::remove_file(file_of(&host.home, database_id, MARK));
        host.cloud_sync.record_catch_up(database_id, None);
    }
}
