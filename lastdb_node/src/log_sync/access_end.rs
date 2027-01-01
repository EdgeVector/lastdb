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
//!
//! The clock of the relay decides when access ends. The look keeps the time that the relay
//! answered with. Where that time is missing, or still before the end, the database moves at
//! once and again when no accepted clock can be behind the end any more.

use std::path::{Path, PathBuf};

use mutation_log::{GrantBook, Role};
use serde::{Deserialize, Serialize};

use super::chain_grant::now_ms;
use super::personal::cited;
use crate::host::Host;
use crate::profile::private_fs as disk;

const FILE: &str = "access-end.json";
const LIMIT: usize = 256;
/// How long after an end this device acts. The relay gives its time in whole seconds.
const WAIT_MS: u64 = 1_000;
/// How far the clock of a device may be from the clock of the relay.
const SKEW_MS: u64 = relay_protocol::SKEW_SECS * 1_000;

/// At `at_ms`, or later, the relay said that the database was at `epoch`.
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Look {
    at_ms: u64,
    /// The time of the relay, when its answer had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relay_ms: Option<u64>,
    epoch: u64,
    /// This device opened the prefix that follows, so it sends the snapshot, also after a restart.
    #[serde(default)]
    opened: bool,
}

impl Look {
    /// Whether the relay had ended the access when it answered, as far as is known at `now`.
    fn follows(&self, end: u64, now: u64) -> bool {
        let surely = end.saturating_add(SKEW_MS);
        self.relay_ms.is_some_and(|at| at >= end)
            || self.at_ms >= surely
            || (self.at_ms >= end.saturating_add(WAIT_MS) && now < surely)
    }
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
        let now = now_ms();
        let Some(end) = last_end(host, id, now).await? else {
            return Ok(false);
        };
        let last = self.load(&host.home, id);
        Ok(last.is_none_or(|look| epoch <= look.epoch || !look.follows(end, now)))
    }

    /// The relay was asked at `at_ms`, answered at `relay_ms` of its own time, and said that the
    /// database is at `epoch`. Kept when it is the first look after an end.
    pub(in crate::log_sync) async fn note(
        &mut self,
        host: &Host,
        id: &str,
        epoch: u64,
        (at_ms, relay_ms): (u64, Option<u64>),
    ) -> Result<(), String> {
        let Some(end) = last_end(host, id, at_ms).await? else {
            return Ok(());
        };
        let last = self.load(&host.home, id);
        if last.is_some_and(|look| look.follows(end, at_ms)) {
            return Ok(());
        }
        let look = Look {
            at_ms,
            relay_ms,
            epoch,
            opened: false,
        };
        self.keep(&host.home, id, look);
        Ok(())
    }

    /// This device opened the prefix after `epoch`.
    pub(in crate::log_sync) fn opened(&mut self, home: &Path, id: &str, epoch: u64) {
        if let Some(look) = self.load(home, id).filter(|look| look.epoch == epoch) {
            let opened = true;
            self.keep(home, id, Look { opened, ..look });
        }
    }

    /// Whether this device opened the prefix of `epoch` for an access end.
    pub(in crate::log_sync) fn is_ours(&mut self, home: &Path, id: &str, epoch: u64) -> bool {
        self.load(home, id)
            .is_some_and(|look| look.opened && look.epoch.checked_add(1) == Some(epoch))
    }

    /// The copy in memory keeps a disk that takes no writes from causing move after move.
    fn keep(&mut self, home: &Path, id: &str, look: Look) {
        self.last = Some(look);
        let written = serde_json::to_vec(&look)
            .map_err(std::io::Error::from)
            .and_then(|bytes| disk::write_private(&path(home, id), &bytes));
        if let Err(error) = written {
            tracing::warn!(target: "lastdbd::log_sync", id, %error, "an access end look was not kept");
        }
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

/// When the access of each reader ends: the latest end of all their grants, and of public read,
/// which lets everybody in.
fn ends(book: &GrantBook) -> impl Iterator<Item = u64> + '_ {
    let state = book.state();
    let any = state.any_end();
    state
        .members()
        .filter_map(move |(key, _)| state.end_of(&key, Role::Read))
        .map(move |end| end.max(any.unwrap_or(0)))
        .chain(any)
}

/// The latest end that this device acts on at `at_ms`.
async fn last_end(host: &Host, id: &str, at_ms: u64) -> Result<Option<u64>, String> {
    let Some(database) = host.databases.get(id) else {
        return Ok(None);
    };
    let book = cited::grant_book(&database.store).await?;
    let ended = ends(&book)
        .filter(|end| end.saturating_add(WAIT_MS) <= at_ms)
        .max();
    Ok(ended)
}

/// When to look at the ends again.
pub(in crate::log_sync) fn next(book: &GrantBook) -> Option<u64> {
    let now = now_ms();
    ends(book)
        .flat_map(|end| [WAIT_MS, SKEW_MS].map(|wait| end.saturating_add(wait)))
        .filter(|&at| at > now)
        .min()
}
