//! Newer snapshots of an owned database.
//!
//! One is due when enough was written since the last, when a person asks, or when the access of
//! a reader ended. The log first moves to a fresh prefix. Then a turn cuts the database. For the cut alone, new local writes
//! wait up to a few seconds while the last log files of this device go up. The upload goes on
//! beside the turns: writes go to the new log and never wait for it. It sends the files, then
//! the manifest, then the signed fact that names it. An upload that stops part way leaves the last
//! snapshot and the log after it in place, and a new cut is sent to the same prefix. A
//! published snapshot is followed by the removal of what it replaces ([`clear`]).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cloud_log_storage::{
    LatestSnapshot, OwnedDatabase, SnapshotPlace, StreamRegistry, WriteCondition,
};
use tokio::sync::{Semaphore, SemaphorePermit};
use zeroize::Zeroizing;

use super::{attachment_index, SelectedSnapshot, SnapshotScope};
use crate::host::cloud_sync::SnapshotState;
use crate::host::Host;
use crate::log_sync::access_end::Looks;
use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::direct_r2::{DevPaths, DirectRead, DirectWriter, OwnerProgress};
use crate::log_sync::personal::direct_capture::{capture, CapturedOwnerSnapshot};
use crate::log_sync::personal::snapshot_state::{Report, SNAPSHOT};
use crate::log_sync::personal::{
    attachment_repair, note_billing_error, snapshot_due as limits, snapshot_known as known, Ctx,
};
use crate::log_sync::relay::RelayClient;

mod clear;
pub(super) mod upload;

/// A snapshot is due once this many log files follow the last one. A device that starts from it
/// asks for each of them.
const FILES: u64 = 5_000;
/// How long an attempt that did not publish holds off the next one that nobody asked for.
const PAUSE: Duration = Duration::from_secs(10 * 60);
/// When to look again while a write is unsettled or another snapshot is on its way.
pub(in crate::log_sync) const AGAIN: Duration = Duration::from_secs(30);

/// One snapshot of the process at a time: it holds the files of its cut on disk.
pub(super) static ONE: Semaphore = Semaphore::const_new(1);

/// Whether a snapshot of this process is on its way.
pub(in crate::log_sync) fn busy() -> bool {
    ONE.available_permits() == 0
}

/// What a turn knows about its database.
pub(in crate::log_sync) struct Turn<'a> {
    pub host: &'a Host,
    pub id: &'a str,
    pub read: &'a DirectRead,
    pub relay: &'a str,
    pub paths: &'a DevPaths,
    /// `None` while the first snapshot of the present prefix is on its way.
    pub latest: Option<&'a LatestSnapshot>,
    pub roster: &'a StreamRegistry,
    pub progress: &'a OwnerProgress,
    pub writer: Option<&'a str>,
}

/// The last snapshot of one database, and the next one between its cut and its upload.
#[derive(Default)]
pub(in crate::log_sync) struct Renewals {
    last: Option<(Arc<SelectedSnapshot>, Instant)>,
    hold: Option<Instant>,
    /// The hold follows a failure, not a cut.
    broke: bool,
    /// This node opened the present prefix, so it sends the snapshot at once.
    opened: bool,
    /// When this node first saw the present prefix without its snapshot.
    moving: Option<Instant>,
    /// Counts the cuts. A newer one ends the cleanup of the one before.
    cuts: Arc<AtomicU64>,
    ready: Option<Renewal>,
    /// When local writes last waited for a cut.
    paused: Option<Instant>,
    /// What this node saw of the relay after the access of a reader ended.
    pub(in crate::log_sync) looks: Looks,
}

/// A cut to publish on the present prefix.
pub(in crate::log_sync) struct Renewal {
    cut: CapturedOwnerSnapshot,
    /// The last complete snapshot, on the prefix before.
    from: (SnapshotPlace, SelectedSnapshot),
    /// A snapshot that is on this prefix already, but did not complete the move.
    last: Option<Arc<SelectedSnapshot>>,
    roster: StreamRegistry,
    request: Option<String>,
    taken_at_ms: u64,
    started: Instant,
    cuts: Arc<AtomicU64>,
    one: SemaphorePermit<'static>,
}

impl Renewals {
    pub(in crate::log_sync) fn take(&mut self) -> Option<Renewal> {
        self.ready.take()
    }

    /// The log is on the prefix after `epoch`, and this node opened it.
    pub(in crate::log_sync) fn opened(&mut self, host: &Host, id: &str, epoch: u64) {
        self.opened = true;
        // The pause after the last cut must not hold back the snapshot of this prefix.
        (self.hold, self.broke) = (None, false);
        self.looks.opened(&host.home, id, epoch);
    }

    /// Whether to take the next step to a snapshot now.
    pub(in crate::log_sync) async fn wanted(&mut self, turn: &Turn<'_>) -> bool {
        if SNAPSHOT.waiting(&turn.host.home, turn.id).is_some() {
            return true;
        }
        let held = self.hold.is_some_and(|until| Instant::now() < until);
        let Some(latest) = turn.latest else {
            if held {
                return false;
            }
            // The node that opened the prefix sends the snapshot. Another one steps in later.
            let seen = *self.moving.get_or_insert_with(Instant::now);
            let epoch = turn.progress.prefix_epoch;
            return self.opened
                || seen.elapsed() >= PAUSE
                || self.looks.is_ours(&turn.host.home, turn.id, epoch);
        };
        (self.opened, self.moving) = (false, None);
        // The end of a reader's access waits for a failed attempt, not for a recent snapshot.
        if !(held && self.broke) {
            let epoch = turn.progress.prefix_epoch;
            match self.looks.move_due(turn.host, turn.id, epoch).await {
                Ok(true) => return true,
                Ok(false) => {}
                Err(error) => {
                    self.failed(turn.host, turn.id, &error);
                    return false;
                }
            }
        }
        if held {
            return false;
        }
        match self.last(turn, latest).await {
            Ok((last, seen)) => due(turn, &last, seen),
            Err(error) => {
                self.failed(turn.host, turn.id, &error);
                false
            }
        }
    }

    /// Whether local writes may wait for a cut now. A slow network must not hold them up again
    /// and again.
    pub(in crate::log_sync) fn may_pause(&mut self) -> bool {
        let rested = self.paused.is_none_or(|at| at.elapsed() >= AGAIN);
        if rested {
            self.paused = Some(Instant::now());
        }
        rested
    }

    /// Cut the snapshot that follows `from`. Returns when to look again if it could not. A
    /// failure never fails the turn.
    pub(in crate::log_sync) async fn renew(
        &mut self,
        turn: &Turn<'_>,
        from: (SnapshotPlace, SelectedSnapshot),
    ) -> Option<Duration> {
        let request = SNAPSHOT.waiting(&turn.host.home, turn.id);
        match self.cut(turn, from, request).await {
            Ok(true) => None,
            Ok(false) => Some(AGAIN),
            Err(error) => {
                self.failed(turn.host, turn.id, &error);
                None
            }
        }
    }

    /// Hold off the next attempt, and answer the request that this one was for.
    pub(in crate::log_sync) fn failed(&mut self, host: &Host, id: &str, error: &str) {
        tracing::warn!(target: "lastdbd::log_sync", id, %error, "a newer direct R2 snapshot failed");
        self.hold = Some(Instant::now() + PAUSE);
        self.broke = true;
        if let Some(nonce) = SNAPSHOT.waiting(&host.home, id) {
            SNAPSHOT.fail(&host.home, id, &nonce, error);
        }
    }

    /// False when it cannot be cut yet.
    async fn cut(
        &mut self,
        turn: &Turn<'_>,
        from: (SnapshotPlace, SelectedSnapshot),
        request: Option<String>,
    ) -> Result<bool, String> {
        let last = match turn.latest {
            Some(latest) => Some(self.last(turn, latest).await?.0),
            None => None,
        };
        let Ok(one) = ONE.try_acquire() else {
            return Ok(false);
        };
        let (taken_at_ms, started) = (now_ms(), Instant::now());
        let held = last.as_ref().map_or(0, |last| last.latest.revision);
        let revision = held.checked_add(1);
        let captured = capture(
            turn.host,
            turn.id,
            turn.roster,
            (&turn.paths.cursor_file, &turn.paths.bundle_journal),
            revision.ok_or("direct R2 snapshot revision overflow")?,
            RelayClient::named_files_at(turn.relay),
        )
        .await?;
        let Some(cut) = captured else {
            return Ok(false);
        };
        // Lifted when a newer snapshot shows up.
        self.hold = Some(Instant::now() + PAUSE);
        self.broke = false;
        self.cuts.fetch_add(1, Ordering::AcqRel);
        self.ready = Some(Renewal {
            cut,
            from,
            last,
            roster: turn.roster.clone(),
            request,
            taken_at_ms,
            started,
            cuts: Arc::clone(&self.cuts),
            one,
        });
        Ok(true)
    }

    /// The newest snapshot, and when this node first saw it.
    async fn last(
        &mut self,
        turn: &Turn<'_>,
        latest: &LatestSnapshot,
    ) -> Result<(Arc<SelectedSnapshot>, Instant), String> {
        if let Some((last, seen)) = &self.last {
            if last.latest == *latest {
                return Ok((Arc::clone(last), *seen));
            }
        }
        let selected = select(turn, turn.progress.prefix.clone(), Some(latest)).await?;
        super::owner::record_selected(
            turn.host,
            turn.id,
            turn.relay,
            turn.writer,
            &selected,
            SnapshotState::Published,
        );
        let last = (Arc::new(selected), Instant::now());
        self.last = Some(last.clone());
        self.hold = None;
        Ok(last)
    }
}

/// The verified snapshot on `prefix`.
pub(in crate::log_sync) async fn select(
    turn: &Turn<'_>,
    prefix: Option<String>,
    latest: Option<&LatestSnapshot>,
) -> Result<SelectedSnapshot, String> {
    let seed = Zeroizing::new(turn.host.keypair.secret_key_bytes());
    let owned = OwnedDatabase {
        database_id: turn.id.to_owned(),
        creation_id: turn.progress.creation_id.clone(),
    };
    SnapshotScope::from_seed(&seed)
        .with_prefix(prefix)
        .select(turn.read, &owned, latest)
        .await?
        .ok_or_else(|| "direct R2 has no snapshot to follow".into())
}

/// The rules of [`limits`], and [`FILES`]. The cursors alone tell how much came after `last`.
fn due(turn: &Turn<'_>, last: &SelectedSnapshot, seen: Instant) -> bool {
    let (mut entries, mut files) = (0u64, 0u64);
    for (stream, at) in &turn.progress.streams {
        let held = last
            .manifest
            .cursors
            .iter()
            .find(|row| row.stream == *stream);
        let file = held.map_or(1, |row| row.next_bundle_index.get());
        let new_files = at.next_bundle_index.get().saturating_sub(file);
        files += new_files;
        // The snapshot holds what a writer that registered later had sent before. Its files
        // alone are new, with at least one entry each.
        entries += held.map_or(new_files, |row| {
            at.next_mutation_seq.saturating_sub(row.next_mutation_seq)
        });
    }
    if entries >= limits::ENTRIES || files >= FILES {
        return true;
    }
    let bytes: u64 = last.manifest.files.iter().map(|file| file.bytes).sum();
    if entries < limits::SMALL_ENTRIES || bytes > limits::SMALL_BYTES {
        return false;
    }
    // Only the device that took a snapshot knows its time. Another one counts from when it saw it.
    known::known(&turn.host.home, turn.id)
        .filter(|held| held.manifest_blob_id.as_ref() == Some(&last.latest.manifest_sha256))
        .and_then(|held| held.taken_at_ms)
        .map_or_else(
            || seen.elapsed() >= Duration::from_millis(limits::SMALL_PAUSE_MS),
            limits::rested,
        )
}

impl Renewal {
    /// Upload and name the snapshot, answer the request it serves, then remove what it replaces.
    pub(in crate::log_sync) async fn publish(
        self,
        host: &Host,
        read: &DirectRead,
        write: &DirectWriter,
        relay: &str,
    ) {
        let Self {
            cut,
            from: (place, prior),
            last,
            roster,
            request,
            taken_at_ms,
            started,
            cuts,
            one,
        } = self;
        let cut_number = cuts.load(Ordering::Acquire);
        let ctx = Ctx {
            host,
            target: Arc::clone(&cut.target),
            log: None,
        };
        let (home, id) = (&host.home, ctx.database_id.as_str());
        let resting = known::resting_state(home, id);
        let write = &write.with_prefix(Some(roster.generation.clone()));
        let job = upload::Job {
            ctx: &ctx,
            read,
            write,
            relay,
            prior: Some((&prior, place.prefix.as_deref())),
            last: last.as_deref(),
            first: None,
            roster: &roster,
            taken_at_ms,
            started,
        };
        let mut published = None;
        match job.run(cut).await {
            Ok((report, snapshot)) => {
                tracing::info!(target: "lastdbd::log_sync", id, revision = report.seq, files = report.files, uploaded = report.uploaded_files, "direct R2 snapshot published");
                if let Some(nonce) = request {
                    if let Err(error) = SNAPSHOT.finish(home, id, &nonce, &report) {
                        tracing::warn!(target: "lastdbd::log_sync", %error, "snapshot request could not be answered");
                    }
                }
                published = Some(snapshot);
            }
            Err(error) => {
                known::mark(&ctx, resting.0, resting.1);
                // A repaired file goes up as an ordinary write first. The request waits for it.
                if error != attachment_repair::RECUT {
                    note_billing_error(host, id, true, &error);
                    tracing::warn!(target: "lastdbd::log_sync", id, %error, "a newer direct R2 snapshot failed");
                    if let Some(nonce) = request {
                        SNAPSHOT.fail(home, id, &nonce, &error);
                    }
                }
            }
        }
        // Not before the request is answered, so no turn serves it twice.
        drop(one);
        if let Some(snapshot) = published {
            let newest = || cuts.load(Ordering::Acquire) == cut_number;
            let seed = Zeroizing::new(host.keypair.secret_key_bytes());
            snapshot
                .clear(write, &seed, id, place.prefix.as_deref(), newest)
                .await;
        }
    }
}
