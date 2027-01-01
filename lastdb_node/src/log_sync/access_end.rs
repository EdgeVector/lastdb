//! Moving a shared database once somebody's access to it has ended.
//!
//! The relay names the place of a database only to a caller who may read it. A reader whose
//! grant ended still knows the last place, and can read there until the log moves to a prefix
//! that was opened after the end. The signed grants say when each end is, whether the owner
//! removed the reader or the grant ran out, so nothing has to be written down for that.
//!
//! The proof of such a move is a look at the relay. Once the end has passed, this device asks
//! the relay for the prefix epoch. A higher epoch was opened after the look, by whichever owner
//! device. A move that another device made before the end leaves the look still to come, so it
//! does not count. Losing the kept look costs one more move, never a missed one.

use std::path::{Path, PathBuf};

use mutation_log::{GrantBook, Role};
use serde::{Deserialize, Serialize};

use super::chain_grant::now_ms;
use super::personal::cited;
use crate::host::Host;
use crate::profile::private_fs as disk;

const FILE: &str = "access-end.json";
const LIMIT: usize = 256;
/// How much later than the end this device acts. The clock of the relay decides when access
/// ends, and it can be a little behind.
const CLOCK_ALLOWANCE_MS: u64 = 500;

/// At `at_ms`, or later, the relay said that the database was at `epoch`.
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Look {
    at_ms: u64,
    epoch: u64,
}

/// The last look of this device at one database after an access end.
#[derive(Default)]
pub(in crate::log_sync) struct Looks {
    last: Option<Look>,
    loaded: bool,
}

impl Looks {
    /// Whether the access of a reader ended, and the move to `epoch` is not known to be later.
    pub(in crate::log_sync) async fn move_due(
        &mut self,
        host: &Host,
        id: &str,
        epoch: u64,
    ) -> Result<bool, String> {
        let Some(ended) = last_end(host, id, now_ms()).await? else {
            return Ok(false);
        };
        let last = self.load(&host.home, id);
        Ok(last.is_none_or(|look| look.at_ms < ended || epoch <= look.epoch))
    }

    /// The relay was asked at `at_ms` and said that the database is at `epoch`. Kept when it is
    /// the first look after an end.
    pub(in crate::log_sync) async fn note(
        &mut self,
        host: &Host,
        id: &str,
        epoch: u64,
        at_ms: u64,
    ) -> Result<(), String> {
        let Some(ended) = last_end(host, id, at_ms).await? else {
            return Ok(());
        };
        let last = self.load(&host.home, id);
        if last.is_some_and(|look| look.at_ms >= ended) {
            return Ok(());
        }
        let look = Look { at_ms, epoch };
        // The copy in memory keeps a disk that takes no writes from causing move after move.
        self.last = Some(look);
        let bytes = serde_json::to_vec(&look).map_err(|error| error.to_string())?;
        if let Err(error) = disk::write_private(&path(&host.home, id), &bytes) {
            tracing::warn!(target: "lastdbd::log_sync", id, %error, "an access end look was not kept");
        }
        Ok(())
    }

    fn load(&mut self, home: &Path, id: &str) -> Option<Look> {
        if !self.loaded {
            self.loaded = true;
            let bytes = disk::read_limited(&path(home, id), LIMIT).ok().flatten();
            self.last = bytes.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        }
        self.last
    }
}

fn path(home: &Path, id: &str) -> PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(id)
        .join(FILE)
}

/// When to act on the end of each reader's access: the latest end of all their grants, and of
/// public read, which lets everybody in.
fn ends(book: &GrantBook) -> impl Iterator<Item = u64> + '_ {
    let state = book.state();
    let any = state.any_end();
    state
        .members()
        .filter_map(move |(key, _)| state.end_of(&key, Role::Read))
        .map(move |end| end.max(any.unwrap_or(0)))
        .chain(any)
        .map(|end| end.saturating_add(CLOCK_ALLOWANCE_MS))
}

/// The latest end that has passed at `at_ms`.
async fn last_end(host: &Host, id: &str, at_ms: u64) -> Result<Option<u64>, String> {
    let Some(database) = host.databases.get(id) else {
        return Ok(None);
    };
    let book = cited::grant_book(&database.store).await?;
    let ended = ends(&book).filter(|&end| end <= at_ms).max();
    Ok(ended)
}

/// The next end that is still ahead.
pub(in crate::log_sync) fn next(book: &GrantBook) -> Option<u64> {
    let now = now_ms();
    ends(book).filter(|&end| end > now).min()
}
