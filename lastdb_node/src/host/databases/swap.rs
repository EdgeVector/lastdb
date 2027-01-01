//! Put the files of a snapshot in the place of an open store's files.
//!
//! The old files stay beside the new ones until the new store holds everything that only this
//! device had. A start that finds them puts them back: the swap did not get that far.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The new files, before they are in place.
const STAGED: &str = "swap-new";
/// The files of the store that is being replaced.
const KEPT: &str = "swap-old";
/// The same, once they are not needed any more.
const DONE: &str = "swap-done";

/// The folders of one swap. They are beside the folder of the store.
pub(crate) struct Swap {
    live: PathBuf,
}

impl Swap {
    /// A swap of the store in `live`, with no new files yet.
    ///
    /// # Errors
    /// Refuses while the files of an earlier swap are still kept.
    pub(crate) fn begin(live: &Path) -> io::Result<Self> {
        let swap = Self {
            live: live.to_path_buf(),
        };
        if swap.kept().try_exists()? {
            return Err(io::Error::other(
                "an earlier swap of this store did not end",
            ));
        }
        remove(&swap.staged())?;
        remove(&swap.at(DONE))?;
        Ok(swap)
    }

    fn at(&self, name: &str) -> PathBuf {
        self.live.with_file_name(name)
    }

    /// Where the new files go first.
    pub(crate) fn staged(&self) -> PathBuf {
        self.at(STAGED)
    }

    /// Where the old files are from [`Self::install`] to [`Self::finish`].
    pub(crate) fn kept(&self) -> PathBuf {
        self.at(KEPT)
    }

    /// Put the new files in place. The store is closed.
    pub(crate) fn install(&self) -> io::Result<()> {
        fs::rename(&self.live, self.kept())?;
        if let Err(error) = fs::rename(self.staged(), &self.live) {
            self.undo()?;
            return Err(error);
        }
        self.sync()
    }

    /// Put the old files back, if they are kept, and drop the new ones.
    pub(crate) fn undo(&self) -> io::Result<()> {
        if self.kept().try_exists()? {
            remove(&self.live)?;
            fs::rename(self.kept(), &self.live)?;
            self.sync()?;
        }
        remove(&self.staged())
    }

    /// The new store holds everything: drop the old files. The rename decides, since a folder
    /// is not removed in one step.
    pub(crate) fn finish(&self) -> io::Result<()> {
        fs::rename(self.kept(), self.at(DONE))?;
        self.sync()?;
        if let Err(error) = remove(&self.at(DONE)) {
            tracing::warn!(target: "lastdbd::log_sync", %error, "the files of a replaced store are still there");
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        match self.live.parent() {
            Some(parent) => fs::File::open(parent)?.sync_all(),
            None => Ok(()),
        }
    }
}

/// Undo a swap that a stop interrupted. The caller holds the home, and the store is closed.
pub(crate) fn recover(live: &Path) -> io::Result<()> {
    let swap = Swap {
        live: live.to_path_buf(),
    };
    swap.undo()?;
    remove(&swap.at(DONE))
}

fn remove(folder: &Path) -> io::Result<()> {
    match fs::remove_dir_all(folder) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}
