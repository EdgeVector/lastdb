//! Move the installed snapshot of a database into the place of its store.
//!
//! A database that is behind what the relay kept takes the newest snapshot in place of its
//! store (`log_sync` catch-up). The snapshot's files are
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
//! A closed store lets go of its files when its last handle drops, which a step that runs
//! beside the store can delay. So the start waits until nothing holds a store ([`released`])
//! before it opens one again, and [`move_in`] refuses a store that is still held.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use fold_db::storage::disk_pack::store_is_released;

/// The file in the staging folder that says the move into the store began.
const MOVING: &str = disk_format::layout::RESTORE_MOVING_FILE;
/// What the snapshot replaces. Everything else in the store's folder stays where it is.
const PIECES: [&str; 4] = disk_format::layout::SNAPSHOT_PIECES;

/// How long a start waits for the stores it closed to let go of their files.
const RELEASE: Duration = Duration::from_secs(30);
/// How long that wait rests between two looks.
const RELEASE_REST: Duration = Duration::from_millis(20);

/// A move began in this process and waits for its store to open again.
static WAITING: AtomicBool = AtomicBool::new(false);

/// Why a move could not be durably marked, including whether its marker may still exist.
pub(crate) struct BeginError {
    source: std::io::Error,
    may_have_begun: bool,
}

impl BeginError {
    pub(crate) fn may_have_begun(&self) -> bool {
        self.may_have_begun
    }
}

impl std::fmt::Display for BeginError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(formatter)
    }
}

/// After a start closed the stores in `folders`: wait until nothing holds one of them open.
/// `false` when one is still held after [`RELEASE`], or cannot be looked at. This process then
/// opens no store and moves none: it starts again in place, and a new process holds nothing.
/// It rests on the calling thread, so the caller is not a task of the runtime.
pub fn released(folders: &[PathBuf]) -> bool {
    let started = Instant::now();
    loop {
        let free: std::io::Result<bool> = folders
            .iter()
            .try_fold(true, |free, folder| Ok(free && store_is_released(folder)?));
        match free {
            Ok(true) => return true,
            Ok(false) if started.elapsed() < RELEASE => std::thread::sleep(RELEASE_REST),
            Ok(false) => return false,
            Err(error) => {
                tracing::warn!(target: "lastdbd::boot", %error, "a closed store could not be looked at");
                return false;
            }
        }
    }
}

/// True, once, when a move began or [`open_again`] ran since the last call: the stores must
/// open again before the node serves.
pub fn take_waiting() -> bool {
    WAITING.swap(false, Ordering::AcqRel)
}

/// The start changed the device id: the stores open again before the node serves, so that every
/// one signs with the new id.
pub(crate) fn open_again() {
    WAITING.store(true, Ordering::Release);
}

/// The folder a snapshot of the store at `store` is installed in, beside it.
pub(crate) fn staging_of(store: &Path) -> PathBuf {
    let mut name = store.file_name().unwrap_or_default().to_os_string();
    name.push(disk_format::layout::DATABASE_RESTORE_SUFFIX);
    store.with_file_name(name)
}

/// Mark the move of the snapshot installed beside `store` as begun. The next open of the store
/// moves it in.
pub(crate) fn begin(store: &Path) -> Result<(), BeginError> {
    match begin_before_first_open(store) {
        Ok(()) => {
            WAITING.store(true, Ordering::Release);
            Ok(())
        }
        Err(source) => {
            let marker = staging_of(store).join(MOVING);
            let may_have_begun = !matches!(
                marker.symlink_metadata(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound
            );
            if may_have_begun {
                WAITING.store(true, Ordering::Release);
            }
            Err(BeginError {
                source,
                may_have_begun,
            })
        }
    }
}

/// Mark the move of the snapshot installed beside `store` as begun, for a database that has
/// no store yet: its first open moves the snapshot in, so no store opens again for it.
pub(crate) fn begin_before_first_open(store: &Path) -> std::io::Result<()> {
    let staged = staging_of(store);
    std::fs::write(staged.join(MOVING), b"1")?;
    std::fs::File::open(&staged)?.sync_all()
}

/// True when a snapshot move has been marked as begun and awaits the next store open.
pub(crate) fn is_moving(store: &Path) -> bool {
    staging_of(store).join(MOVING).is_file()
}

/// True when `database_id` has a `replacing` catch-up mark (or an unreadable/invalid mark)
/// on disk. Used during boot so unadopted snapshots stay held until startup catch-up settles.
pub(crate) fn has_replacing_mark(home: &Path, database_id: &str) -> bool {
    let path = home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(disk_format::layout::LOG_SYNC_RESTORE_PENDING_FILE);
    match crate::profile::private_fs::read_limited(&path, 64 << 20) {
        Ok(None) => false,
        Ok(Some(bytes)) => matches!(
            serde_json::from_slice::<disk_format::dto_sync::CatchUpMarkFile>(&bytes),
            Ok(disk_format::dto_sync::CatchUpMarkFile::Replacing { .. }) | Err(_)
        ),
        Err(_) => true,
    }
}

/// The temporary name of an already-moved staging folder while it is being removed.
fn done_of(store: &Path) -> PathBuf {
    let mut name = store.file_name().unwrap_or_default().to_os_string();
    name.push(disk_format::layout::DATABASE_RESTORE_SUFFIX);
    name.push(".done");
    store.with_file_name(name)
}

/// Before the store at `store` opens: when a move was marked as begun, move the marker,
/// `records` and `blobs` of the installed snapshot into the store's folder. A stop at any
/// point leaves the mark of the move, and the next call goes on: a piece that is moved is no
/// longer in the staging folder. Nothing happens when no move began.
pub(crate) fn move_in(store: &Path) -> Result<(), String> {
    let failed = |error: std::io::Error| {
        format!("the snapshot of a database could not be moved into its store: {error}")
    };
    let done = done_of(store);
    remove(&done).map_err(failed)?;
    let staged = staging_of(store);
    if !staged.join(MOVING).is_file() {
        return Ok(());
    }
    // The files move only under a store that nothing holds open. The mark of the move stays,
    // so the next open of the store goes on.
    if !store_is_released(store).map_err(failed)? {
        return Err(
            "the snapshot of a database cannot move into a store that is still open".to_owned(),
        );
    }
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
    clear_local_file_refs(store).map_err(failed)?;
    std::fs::File::open(store)
        .and_then(|folder| folder.sync_all())
        .map_err(failed)?;
    for piece in PIECES {
        remove(&old(piece)).map_err(failed)?;
    }
    // Atomically move the staging folder aside before recursive removal so a crash
    // mid-deletion never leaves a partial staging folder behind.
    std::fs::rename(&staged, &done).map_err(failed)?;
    if let Some(parent) = done.parent().filter(|path| !path.as_os_str().is_empty()) {
        std::fs::File::open(parent)
            .and_then(|folder| folder.sync_all())
            .map_err(failed)?;
    }
    remove(&done).map_err(failed)
}

/// Drop any pre-replacement local file reference sidecars so reads and future snapshots use the
/// snapshot's own sealed CAS bytes rather than stale device-local references.
fn clear_local_file_refs(store: &Path) -> std::io::Result<()> {
    remove(&store.join(disk_format::layout::LOCAL_FILE_REFS_FILE))?;
    for entry in std::fs::read_dir(store)? {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|s| s.starts_with("local-file-refs.") && s.ends_with(".tmp"))
        {
            remove(&entry.path())?;
        }
    }
    Ok(())
}

/// Remove a file or a folder. Nothing there is not an error.
fn remove(path: &Path) -> std::io::Result<()> {
    match path.symlink_metadata() {
        Ok(held) if held.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(_) => Ok(()),
    }
}
