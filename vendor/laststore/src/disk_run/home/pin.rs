//! Hold the state of a home at one point without making its writers wait for files.

use super::manifest::CURRENT;
use super::memory::Memory;
use super::read::{RunRoot, RunSnapshot};
use super::{invalid, open_nofollow, RunHome, RUN_HOME_MARKER};
use crate::Result;
use std::sync::{Arc, MutexGuard, TryLockError};

/// The commits of a home up to one point. No other seal runs while this is held, so
/// [`Pin::finish`] can write exactly these commits.
pub struct Pin<'a> {
    home: &'a RunHome,
    seal: MutexGuard<'a, ()>,
    frontier: u64,
    /// The files, for a home whose commits are all in runs already.
    held: Option<RunSnapshot>,
}

impl RunHome {
    /// Hold the state of this moment. No file is written: logged commits are set aside, and
    /// later ones go to another part of the memory layer. The caller keeps other commits out
    /// only until this returns.
    ///
    /// `None` while a seal is running or unfinished: call [`RunHome::seal_log`], which waits
    /// for it, and try again.
    pub fn pin(&self) -> Result<Option<Pin<'_>>> {
        self.refuse_if_poisoned()?;
        let seal = match self.seal_mutex.try_lock() {
            Ok(seal) => seal,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => return Ok(None),
        };
        let _commit = self.commit_lock()?;
        if self.held().mem.has_frozen() {
            return Ok(None);
        }
        let log = self.log.as_ref().filter(|log| !log.is_closed());
        if log.is_some() {
            self.freeze(log)?;
        }
        let frontier = self.held().total_frontier();
        // Without an open log, each commit publishes a run of its own.
        let held = match log {
            Some(_) => None,
            None => Some(self.hold_files(frontier)?),
        };
        Ok(Some(Pin {
            home: self,
            seal,
            frontier,
            held,
        }))
    }

    /// Hold the files of CURRENT, which must contain exactly the commits up to `frontier`.
    fn hold_files(&self, frontier: u64) -> Result<RunSnapshot> {
        let _publish = self.publish_lock()?;
        self.refuse_if_poisoned()?;
        let mut state = (*self.held()).clone();
        // Commits after the pin are in the log only.
        state.mem = Memory::default();
        if state.frontier != frontier {
            return Err(invalid("disk run home: CURRENT is not at the held state"));
        }
        Ok(RunSnapshot {
            descriptor: open_nofollow(&self.path().join(RUN_HOME_MARKER))?,
            current: open_nofollow(&self.path().join(CURRENT))?,
            root: RunRoot(Arc::new(state)),
            home: self.path().to_path_buf(),
        })
    }
}

impl Pin<'_> {
    /// Write the commits set aside as a run, and hold the files of this state.
    pub fn finish(self) -> Result<RunSnapshot> {
        let _seal = self.seal;
        if let Some(held) = self.held {
            return Ok(held);
        }
        self.home.write_frozen()?;
        self.home.hold_files(self.frontier)
    }
}
