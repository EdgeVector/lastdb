//! Move the installed snapshot of a database into the place of its store.
//!
//! A database that is behind what the relay kept takes the newest snapshot in place of its
//! store (`log_sync` catch-up, `docs/designs/catch-up-at-startup.md`). The snapshot's files are
//! installed in a folder beside the store ([`staging_of`]). They move into the store only while
//! no store is open on it: every place that opens a store calls [`move_in`] first. It is the
//! one way a snapshot replaces a store, for the personal database, a shared database this node
//! owns and one it received. No store is closed and opened again under a running node.
//!
//! [`begin`] marks the move as begun. From then on the installed files are the store, and a
//! stop at any point is finished by the next [`move_in`].
//!
//! A start that began a move closes every store and opens them again before it serves, in the
//! same process ([`take_waiting`]): nothing was served yet, so nothing else holds a store.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use fold_db::storage::disk_pack::{CAS_DIR, NODE_MARKER, RUN_DIR};

/// The file in the staging folder that says the move into the store began.
const MOVING: &str = "moving";
/// What the snapshot replaces. Everything else in the store's folder stays where it is.
const PIECES: [&str; 3] = [NODE_MARKER, RUN_DIR, CAS_DIR];

/// A move began in this process and waits for its store to open again.
static WAITING: AtomicBool = AtomicBool::new(false);

/// True, once, when a move began since the last call: the stores must open again before the
/// node serves.
pub fn take_waiting() -> bool {
    WAITING.swap(false, Ordering::AcqRel)
}

/// The folder a snapshot of the store at `store` is installed in, beside it.
pub(crate) fn staging_of(store: &Path) -> PathBuf {
    let mut name = store.file_name().unwrap_or_default().to_os_string();
    name.push(".restore");
    store.with_file_name(name)
}

/// Mark the move of the snapshot installed beside `store` as begun. The next open of the store
/// moves it in.
pub(crate) fn begin(store: &Path) -> std::io::Result<()> {
    let staged = staging_of(store);
    std::fs::write(staged.join(MOVING), b"1")?;
    std::fs::File::open(&staged)?.sync_all()?;
    WAITING.store(true, Ordering::Release);
    Ok(())
}

/// Before the store at `store` opens: when a move was marked as begun, move the marker,
/// `disk-run` and `disk-cas` of the installed snapshot into the store's folder. A stop at any
/// point leaves the mark of the move, and the next call goes on: a piece that is moved is no
/// longer in the staging folder. Nothing happens when no move began.
pub(crate) fn move_in(store: &Path) -> Result<(), String> {
    let staged = staging_of(store);
    if !staged.join(MOVING).is_file() {
        return Ok(());
    }
    let failed = |error: std::io::Error| {
        format!("the snapshot of a database could not be moved into its store: {error}")
    };
    std::fs::create_dir_all(store).map_err(failed)?;
    let old = |piece: &str| store.join(format!("{piece}.old"));
    for piece in PIECES {
        let from = staged.join(piece);
        if from.symlink_metadata().is_err() {
            continue;
        }
        remove(&old(piece)).map_err(failed)?;
        match std::fs::rename(store.join(piece), old(piece)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(failed(error))
            }
            _ => {}
        }
        std::fs::rename(&from, store.join(piece)).map_err(failed)?;
    }
    std::fs::File::open(store)
        .and_then(|folder| folder.sync_all())
        .map_err(failed)?;
    for piece in PIECES {
        remove(&old(piece)).map_err(failed)?;
    }
    remove(&staged).map_err(failed)
}

/// Remove a file or a folder. Nothing there is not an error.
fn remove(path: &Path) -> std::io::Result<()> {
    match path.symlink_metadata() {
        Ok(held) if held.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(_) => Ok(()),
    }
}
