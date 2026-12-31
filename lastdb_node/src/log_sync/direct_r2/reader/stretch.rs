//! How long one read of a writer goes on.

use std::io::Write as _;
use std::time::{Duration, Instant};

use crate::log_sync::direct_r2::public::may_read;
use crate::log_sync::personal::Ctx;

/// How long one read of a writer goes on before the other writers and the uploads of this
/// device have their turn.
const STRETCH: Duration = Duration::from_secs(5);

/// The same for a node that may not read the database yet. It has nothing to upload and nothing
/// to show, and its grant is often the last entry of a long log. A new turn asks for the list of
/// writers and looks at each of them before it reads on.
const WAITING: Duration = Duration::from_secs(20);

pub(super) struct Stretch<'a> {
    ctx: &'a Ctx<'a>,
    started: Instant,
    /// It went on past [`STRETCH`] because the node waits for its grant.
    waited: bool,
    /// It ended, and does not go on again.
    over: bool,
}

impl<'a> Stretch<'a> {
    pub(super) fn new(ctx: &'a Ctx<'a>) -> Self {
        Self {
            ctx,
            started: Instant::now(),
            waited: false,
            over: false,
        }
    }

    /// Whether the read goes on.
    pub(super) async fn goes_on(&mut self) -> bool {
        if self.over {
            return false;
        }
        let spent = self.started.elapsed();
        if spent < STRETCH {
            return true;
        }
        let waits = spent < WAITING
            && !may_read(self.ctx.host, &self.ctx.database_id, &self.ctx.store)
                .await
                .unwrap_or(true);
        self.waited |= waits;
        self.over = !waits;
        waits
    }

    /// Say how long a long read took. A first sync is the usual one.
    pub(super) fn report(&self, files: usize) {
        if self.waited {
            let _ = writeln!(
                std::io::stdout().lock(),
                "lastdbd: database {} read {files} log files in {} ms while it waits for access",
                self.ctx.database_id,
                self.started.elapsed().as_millis()
            );
        }
    }
}
