//! Newer snapshots of an owned database.
//!
//! A turn cuts one when enough was written since the last, or when a person asks. The upload
//! goes on beside the turns, and local writes never wait for it. It sends the files that the
//! last snapshot does not hold, then the manifest, then the signed fact that names it. An
//! upload that stops part way leaves the last snapshot in place, and the next one sends the
//! same objects again. A published snapshot is followed by the removal of what it replaces
//! ([`clear`]).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cloud_log_storage::{LatestSnapshot, OwnedDatabase, StreamRegistry, WriteCondition};
use tokio::sync::{Semaphore, SemaphorePermit};
use zeroize::Zeroizing;

use super::{attachment_index, SelectedSnapshot, SnapshotScope};
use crate::host::Host;
use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::direct_r2::{DevPaths, DirectRead, DirectWriter, OwnerProgress};
use crate::log_sync::personal::direct_capture::{capture, CapturedOwnerSnapshot};
use crate::log_sync::personal::snapshot_state::{Report, SNAPSHOT};
use crate::log_sync::personal::{
    attachment_repair, note_billing_error, snapshot_due as limits, snapshot_known as known, Ctx,
};
use crate::log_sync::relay::RelayClient;

mod clear;
mod rotate;
pub(super) mod upload;

/// A snapshot is due once this many log files follow the last one. A device that starts from it
/// asks for each of them.
const FILES: u64 = 5_000;
/// How long an attempt that did not publish holds off the next one that nobody asked for.
const PAUSE: Duration = Duration::from_secs(10 * 60);
/// When to look again while a write is unsettled or another snapshot is on its way.
const AGAIN: Duration = Duration::from_secs(30);

/// One snapshot of the process at a time: it holds the files of its cut on disk.
pub(super) static ONE: Semaphore = Semaphore::const_new(1);

/// What a turn knows about its database.
pub(in crate::log_sync) struct Turn<'a> {
    pub host: &'a Host,
    pub id: &'a str,
    pub read: &'a DirectRead,
    pub relay: &'a str,
    pub paths: &'a DevPaths,
    pub latest: &'a LatestSnapshot,
    pub roster: &'a StreamRegistry,
    pub progress: &'a OwnerProgress,
    pub writer: Option<&'a str>,
}

/// The last snapshot of one database, and the next one between its cut and its upload.
#[derive(Default)]
pub(in crate::log_sync) struct Renewals {
    last: Option<(Arc<SelectedSnapshot>, Instant)>,
    hold: Option<Instant>,
    /// The revision of the last snapshot that this node published.
    named: Arc<AtomicU64>,
    /// Counts the cuts. A newer one ends the cleanup of the one before.
    cuts: Arc<AtomicU64>,
    ready: Option<Renewal>,
}

/// A cut to publish as the snapshot after `last`.
pub(in crate::log_sync) struct Renewal {
    cut: CapturedOwnerSnapshot,
    last: Arc<SelectedSnapshot>,
    roster: StreamRegistry,
    request: Option<String>,
    taken_at_ms: u64,
    started: Instant,
    named: Arc<AtomicU64>,
    cuts: Arc<AtomicU64>,
    one: SemaphorePermit<'static>,
}

impl Renewals {
    pub(in crate::log_sync) fn take(&mut self) -> Option<Renewal> {
        self.ready.take()
    }

    /// Whether to cut a snapshot now. The caller then reads the newest metadata and calls
    /// [`Self::renew`].
    pub(in crate::log_sync) async fn wanted(&mut self, turn: &Turn<'_>) -> bool {
        if SNAPSHOT.waiting(&turn.host.home, turn.id).is_some() {
            return true;
        }
        if self.hold.is_some_and(|until| Instant::now() < until) {
            return false;
        }
        match self.last(turn).await {
            Ok((last, seen)) => due(turn, &last, seen),
            Err(error) => {
                self.failed(turn, None, &error);
                false
            }
        }
    }

    /// Cut a snapshot. Returns when to look again if it could not. A failure never fails the
    /// turn.
    pub(in crate::log_sync) async fn renew(&mut self, turn: &Turn<'_>) -> Option<Duration> {
        let request = SNAPSHOT.waiting(&turn.host.home, turn.id);
        match self.cut(turn, request.clone()).await {
            Ok(true) => None,
            Ok(false) => Some(AGAIN),
            Err(error) => {
                self.failed(turn, request, &error);
                None
            }
        }
    }

    pub(in crate::log_sync) fn failed(
        &mut self,
        turn: &Turn<'_>,
        request: Option<String>,
        error: &str,
    ) {
        tracing::warn!(target: "lastdbd::log_sync", id = turn.id, %error, "a newer direct R2 snapshot failed");
        self.hold = Some(Instant::now() + PAUSE);
        if let Some(nonce) = request {
            SNAPSHOT.fail(&turn.host.home, turn.id, &nonce, error);
        }
    }

    /// False when it cannot be cut yet.
    async fn cut(&mut self, turn: &Turn<'_>, request: Option<String>) -> Result<bool, String> {
        let (last, seen) = self.last(turn).await?;
        // The one this node named last is not the newest yet.
        if last.latest.revision < self.named.load(Ordering::Acquire) {
            return Ok(false);
        }
        // Another device may have taken one since.
        if request.is_none() && !due(turn, &last, seen) {
            return Ok(true);
        }
        let Ok(one) = ONE.try_acquire() else {
            return Ok(false);
        };
        let (taken_at_ms, started) = (now_ms(), Instant::now());
        let revision = last.latest.revision.checked_add(1);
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
        self.cuts.fetch_add(1, Ordering::AcqRel);
        self.ready = Some(Renewal {
            cut,
            last,
            roster: turn.roster.clone(),
            request,
            taken_at_ms,
            started,
            named: Arc::clone(&self.named),
            cuts: Arc::clone(&self.cuts),
            one,
        });
        Ok(true)
    }

    /// The newest snapshot, and when this node first saw it.
    async fn last(&mut self, turn: &Turn<'_>) -> Result<(Arc<SelectedSnapshot>, Instant), String> {
        if let Some((last, seen)) = &self.last {
            if last.latest == *turn.latest {
                return Ok((Arc::clone(last), *seen));
            }
        }
        let seed = Zeroizing::new(turn.host.keypair.secret_key_bytes());
        let owned = OwnedDatabase {
            database_id: turn.id.to_owned(),
            creation_id: turn.latest.creation_id.clone(),
        };
        let selected = SnapshotScope::from_seed(&seed)
            .with_prefix(turn.progress.prefix.clone())
            .select(turn.read, &owned, Some(turn.latest))
            .await?
            .ok_or("direct R2 has no snapshot to follow")?;
        super::owner::record_selected(turn.host, turn.id, turn.relay, turn.writer, &selected);
        let last = (Arc::new(selected), Instant::now());
        self.last = Some(last.clone());
        self.hold = None;
        Ok(last)
    }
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
        let (sequence, file) = held.map_or((1, 1), |row| {
            (row.next_mutation_seq, row.next_bundle_index.get())
        });
        entries += at.next_mutation_seq.saturating_sub(sequence);
        files += at.next_bundle_index.get().saturating_sub(file);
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
            last,
            roster,
            request,
            taken_at_ms,
            started,
            named,
            cuts,
            one,
        } = self;
        let cut_number = cuts.load(Ordering::Acquire);
        let ctx = Ctx {
            host,
            target: Arc::clone(&cut.target),
        };
        let (home, id) = (&host.home, ctx.database_id.as_str());
        let prior = known::resting_state(home, id);
        let job = upload::Job {
            ctx: &ctx,
            read,
            write,
            relay,
            last: Some(&last),
            first: None,
            roster: &roster,
            taken_at_ms,
            started,
        };
        let mut published = None;
        match job.run(cut).await {
            Ok((report, snapshot)) => {
                named.store(report.seq, Ordering::Release);
                tracing::info!(target: "lastdbd::log_sync", id, revision = report.seq, files = report.files, uploaded = report.uploaded_files, "direct R2 snapshot published");
                if snapshot.is_none() {
                    known::mark(&ctx, prior.0, prior.1);
                }
                if let Some(nonce) = request {
                    if let Err(error) = SNAPSHOT.finish(home, id, &nonce, &report) {
                        tracing::warn!(target: "lastdbd::log_sync", %error, "snapshot request could not be answered");
                    }
                }
                published = snapshot;
            }
            Err(error) => {
                known::mark(&ctx, prior.0, prior.1);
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
            snapshot.clear(write, &seed, id, newest).await;
        }
    }
}
