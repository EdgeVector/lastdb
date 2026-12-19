//! Take a snapshot of the personal database, or of a shared database on an owner device, and
//! name it on the relay. A shared database has one snapshot, on its own snapshot stream.
//!
//! A snapshot is the checkpoint of the signed log. It is the native files of the
//! store, paused at one write boundary, and the stream positions that the store
//! holds at that boundary. A new device installs the files and reads each stream
//! after its position, so it does not replay the history.
//!
//! The steps, in the order that a crash leaves nothing half named:
//!
//! 1. Pause. The store holds its write gate, checks that every accepted write is
//!    acknowledged by the relay and settled, pins the files, and reads the head
//!    rows of the streams. No commit runs in between, so the cut is exact. This is the
//!    only step that needs a quiet instant, and it runs inside a sync turn. The pinned
//!    files and the positions stay valid however many writes follow.
//!
//! Steps 2 to 5 are slow and run in the snapshot lane (`snapshot_lane`), so entries are still
//! sent and acknowledged and the other devices are still read while they run. Steps 6 and 7 run
//! in later sync turns through the persisted sweep mark. The first
//! snapshot of a home that held data before it began to capture runs them inside the turn,
//! because the spool is not sent until that snapshot is named.
//!
//! 2. Hash the files of the cut.
//! 3. Ask the relay what it holds (`blob.list`), upload each file of the manifest that it lacks
//!    by digest and length, then the manifest. The relay is the truth for what is stored: a
//!    record of this device is not asked.
//! 4. Sign a `snapshot` entry on the snapshot stream and append it. Only now does the relay
//!    name the snapshot.
//! 5. Verify: ask the relay again. Every file of the manifest and the manifest are there with
//!    the right length, and one that is gone is uploaded again from the cut, which stays pinned
//!    until here. Only then is the snapshot recorded as published. A sweep that ran before the
//!    entry was appended may have dropped a file that nothing named yet. A sweep after it keeps
//!    them, because the relay drops nothing once the head of the snapshot stream moved. From the
//!    append to the record a mark is on disk (`snapshot-unverified`): if the check does not end,
//!    the next clean turn takes a snapshot again, so an incomplete one does not stay the newest.
//! 6. Mark a trim and sweep as due for this snapshot (`sweep`). Later sync turns first ask the
//!    relay to drop the entries this snapshot covers, then drop every stored
//!    file that this snapshot and the entries after it do not name: the files of the snapshot
//!    before, and the sealed files of the entries the trim dropped. While a new snapshot
//!    uploads, the relay holds the old and the new one, and at no other time.
//!
//! The files are encrypted at rest by the store (the keys come from the node
//! seed), so they are uploaded as they are. The relay sees file names, lengths
//! and digests in the manifest, and stream positions in the entry. It sees no
//! key, value or schema name.
//!
//! When a snapshot is taken: on request (`lastdb cloud snapshot`), and
//! automatically once [`AUTO_SNAPSHOT_ENTRIES`] entries have been applied
//! across all streams of this database since the last snapshot it took.

use std::sync::Arc;
use std::time::Instant;

use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use fold_db::storage::disk_pack::NativeCloudWorkGuard;
use mutation_log::SnapshotThrough;

use super::snapshot_entry::{require_covers_latest, require_empty_for_first, through_of};
use super::snapshot_erase as erase_copy;
use super::snapshot_known as known;
use super::snapshot_lane as lane;
use super::snapshot_manifest as manifest;
use super::snapshot_state::{
    clear_unverified, load_last, record_published, unverified, PublishedCut, Report, SNAPSHOT,
};
use super::snapshot_upload::{
    check_unchanged, elapsed_ms, ensure_creation, upload_and_name, UnchangedCheck, UploadOpts,
    TOO_LARGE,
};
use super::sweep;
use super::{list_streams, Ctx};
use crate::host::cloud_sync::SnapshotState;
use crate::host::Host;
use crate::log_sync::relay::RelayClient;

/// A routine snapshot is taken once this many entries have been applied across
/// all streams of this database since its last snapshot. This is the one place the number is set.
pub(super) const AUTO_SNAPSHOT_ENTRIES: u64 = 25_000;

/// The files and positions of one paused cut, and what the upload needs to finish and to
/// leave the status as it found it.
struct Paused {
    cut: DatabaseSnapshot,
    through: Vec<SnapshotThrough>,
    started: Instant,
    prior: (SnapshotState, Option<String>),
    _work: NativeCloudWorkGuard,
}

/// Take a snapshot if one was requested or the policy says one is due. The pause happens
/// here, inside the turn. The upload goes on in the lane, and the turn returns at once.
///
/// While the lane runs, a new request is not joined to it: its cut is older than the request.
/// The request file stays, and the turn after the lane ends takes a fresh snapshot for it.
pub(super) async fn run(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    host: &Arc<Host>,
) -> Result<(), String> {
    let home = &ctx.host.home;
    let lane_key = lane::key_for(home, &ctx.database_id);
    if lane::busy_for(&lane_key) {
        return Ok(());
    }
    let Some(request) = erase_copy::later_request(home, &ctx.database_id) else {
        return Ok(());
    };
    // A snapshot this device named and could not verify is taken again, as a due one is.
    if request.is_none()
        && (known::waiting(home, &ctx.database_id).is_some()
            || !(unverified(home, &ctx.database_id) || auto_due(ctx, client).await?))
    {
        return Ok(());
    }
    let paused = match pause(ctx, false).await {
        Ok(Some(paused)) => paused,
        // A write is not yet on the relay or not yet settled. Try again next turn.
        Ok(None) => return Ok(()),
        Err(error) => return failed(ctx, request.as_deref(), error),
    };
    known::mark(
        ctx,
        SnapshotState::InProgress,
        Some("hashing the files".into()),
    );
    let (host, base) = (Arc::clone(host), client.base.clone());
    let target = Arc::clone(&ctx.target);
    lane::start_for(&lane_key, &ctx.database_id, move |_lane_id| {
        Box::pin(async move {
            let ctx = Ctx {
                host: &host,
                target,
            };
            upload(&ctx, base, paused, request).await;
        })
    });
    Ok(())
}

/// The lane hashes, uploads, names and verifies one paused snapshot, then persists the work that
/// remains for later sync turns. It returns nothing, because no turn waits for it.
async fn upload(ctx: &Ctx<'_>, base: String, paused: Paused, request: Option<String>) {
    let prior = paused.prior.clone();
    let host = ctx.host;
    let client = match RelayClient::for_host(host, &base) {
        Ok(client) => client,
        Err(error) => {
            known::mark(ctx, prior.0, prior.1);
            if let Some(nonce) = request.as_deref() {
                SNAPSHOT.fail(&host.home, &ctx.database_id, nonce, &error);
            }
            tracing::warn!(target: "lastdbd::log_sync", %error, "snapshot upload could not start");
            return;
        }
    };
    match publish_cut(ctx, &client, paused, false).await {
        Ok((report, fresh)) => {
            tracing::info!(target: "lastdbd::log_sync", seq = report.seq, files = report.files, uploaded = report.uploaded_files, "snapshot published");
            if !fresh {
                known::clear_refusal(&ctx.host.home, &ctx.database_id);
                known::mark(ctx, prior.0, prior.1);
            }
            if let Some(nonce) = &request {
                if let Err(error) =
                    SNAPSHOT.finish(&ctx.host.home, &ctx.database_id, nonce, &report)
                {
                    tracing::warn!(target: "lastdbd::log_sync", %error, "snapshot request could not be answered");
                }
            }
        }
        Err(error) => {
            if !error.starts_with(TOO_LARGE) {
                known::mark(ctx, prior.0, prior.1);
                tracing::warn!(target: "lastdbd::log_sync", %error, "snapshot failed");
            }
            let _ = failed(ctx, request.as_deref(), error);
        }
    }
}

/// A snapshot failed. The request it served, if it is still the current one, learns why and
/// ends. A relay limit is not a failed turn: entries and writes go on, and the status names
/// the problem. No new automatic attempt starts for a while.
///
/// The status is recorded before the error file exists. `lastdb cloud snapshot --wait`
/// returns as soon as that file is there, and a reader of `/api/v2/status` in that moment
/// must already see `blocked` rather than the state from before the attempt.
fn failed(ctx: &Ctx<'_>, request: Option<&str>, error: String) -> Result<(), String> {
    if error.starts_with(TOO_LARGE) {
        known::refused(ctx, &error);
    }
    if let Some(nonce) = request {
        SNAPSHOT.fail(&ctx.host.home, &ctx.database_id, nonce, &error);
    }
    if error.starts_with(TOO_LARGE) {
        return Ok(());
    }
    Err(error)
}

async fn auto_due(ctx: &Ctx<'_>, client: &RelayClient) -> Result<bool, String> {
    let last = load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| known::same_relay(ctx, &client.base, last.relay.as_deref()));
    let (through, seq) = last
        .as_ref()
        .map_or((&[][..], 0), |last| (last.through.as_slice(), last.seq));
    Ok(super::snapshot_entry::entries_since(ctx, through, seq).await? >= AUTO_SNAPSHOT_ENTRIES)
}

/// Publish the first snapshot of a home that held data before it began to capture writes.
pub(super) async fn run_first(ctx: &Ctx<'_>, client: &RelayClient) -> Result<(), String> {
    let request = SNAPSHOT.waiting(&ctx.host.home, &ctx.database_id);
    if request.is_none() {
        if let Some(message) = known::waiting(&ctx.host.home, &ctx.database_id) {
            return Err(message);
        }
    }
    let recut = request.is_some() || known::has_refusal(&ctx.host.home, &ctx.database_id);
    let prior = known::resting_state(&ctx.host.home, &ctx.database_id);
    known::mark(ctx, SnapshotState::InProgress, None);
    let outcome = run_first_inner(ctx, client, recut, request.as_deref()).await;
    match outcome {
        Ok(report) => {
            if let Some(nonce) = request.as_deref() {
                let _ = SNAPSHOT.finish(&ctx.host.home, &ctx.database_id, nonce, &report);
            }
            Ok(())
        }
        Err(error) => {
            // Same order as `failed`: the status the waiter reads is already the outcome
            // when the error file lets `--wait` return.
            if error.starts_with(TOO_LARGE) {
                known::refused(ctx, &error);
            } else {
                known::mark(ctx, prior.0, prior.1);
            }
            if let Some(nonce) = request.as_deref() {
                SNAPSHOT.fail(&ctx.host.home, &ctx.database_id, nonce, &error);
            }
            Err(error)
        }
    }
}

async fn run_first_inner(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    recut: bool,
    request: Option<&str>,
) -> Result<Report, String> {
    if recut
        && super::cited::grant_book(&ctx.store)
            .await?
            .newest()
            .is_empty()
    {
        let streams = erase_copy::listed_after(ctx, client, request).await?;
        require_empty_for_first(ctx, client, &streams).await?;
        let db = ctx.store.db_ops();
        db.recut_initial_snapshot()
            .await
            .map_err(|error| format!("cannot recut initial snapshot: {error}"))?;
    }
    let Some(paused) = pause(ctx, true).await? else {
        return Err("the preserved files of the first snapshot are missing".into());
    };
    let (report, _) = publish_cut(ctx, client, paused, true).await?;
    let opened = ctx.runtime.accepted_status().opened_frontier;
    ctx.runtime
        .note_accepted_snapshot(opened)
        .await
        .map_err(|error| format!("the first snapshot could not be recorded: {error:?}"))?;
    ctx.runtime
        .release_initial_snapshot()
        .map_err(|error| format!("the preserved files could not be removed: {error}"))?;
    tracing::info!(target: "lastdbd::log_sync", seq = report.seq, files = report.files, "first snapshot published");
    Ok(report)
}

/// Pause the files at one write boundary. `None` when a write is not yet on the relay or not
/// yet settled, or when the preserved files of a first snapshot are gone.
async fn pause(ctx: &Ctx<'_>, first: bool) -> Result<Option<Paused>, String> {
    let work = NativeCloudWorkGuard::acquire().map_err(|error| error.to_string())?;
    let started = Instant::now();
    let prior = known::resting_state(&ctx.host.home, &ctx.database_id);
    let db = ctx.store.db_ops();
    let captured = if first {
        db.capture_initial_snapshot().await
    } else {
        db.capture_synced_snapshot().await
    };
    let Some(cut) =
        captured.map_err(|error| format!("cannot pause the database files: {error}"))?
    else {
        return Ok(None);
    };
    Ok(Some(Paused {
        through: through_of(ctx, &cut.heads)?,
        cut,
        started,
        prior,
        _work: work,
    }))
}

/// Hash, upload, name and verify a paused snapshot. Returns its report, and whether it is a new
/// snapshot (false when nothing changed since the last one, which still names the state).
async fn publish_cut(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    paused: Paused,
    first: bool,
) -> Result<(Report, bool), String> {
    let Paused {
        cut,
        through,
        started,
        ..
    } = paused;
    let (cut, (mut files, linked)) = tokio::task::spawn_blocking(move || {
        let files = manifest::cloud_inventory(&cut)?;
        Ok::<_, String>((cut, files))
    })
    .await
    .map_err(|_| "the snapshot inventory stopped".to_owned())??;
    let capture_ms = elapsed_ms(started);
    let uploading = Instant::now();
    let streams = list_streams(ctx, client).await?.unwrap_or_default();
    let previous = require_covers_latest(ctx, client, &streams, &through).await?;
    if first {
        require_empty_for_first(ctx, client, &streams).await?;
    }
    ensure_creation(ctx, client, &streams).await?;
    let head = previous.as_ref().map(|(_, body)| body);
    let recovery = super::recovery_inventory::include(ctx, client, head, &mut files).await?;
    let (cut, attachments) =
        super::attachment_publish::prepare(ctx, client, cut, head, &mut files, linked).await?;
    let mut cached_held = None;
    if let Some(last) = load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| known::same_relay(ctx, &client.base, last.relay.as_deref()))
        .filter(|last| last.manifest.files == files && last.through == through)
    {
        match check_unchanged(ctx, client, &streams, &last).await? {
            UnchangedCheck::Verified => {
                sweep::ensure_due_unless_swept(ctx, &client.base, last.report.seq);
                clear_unverified(ctx);
                return Ok((
                    Report {
                        uploaded_files: attachments.seeded,
                        uploaded_bytes: attachments.seeded_bytes,
                        capture_ms,
                        upload_ms: 0,
                        ..last.report
                    },
                    false,
                ));
            }
            UnchangedCheck::NeedsPublish(held) => cached_held = held,
        }
    }
    let existing_snap_seq = previous.map_or(0, |(head, _)| head.seq);
    let list = manifest::for_publication(files, linked)?;
    let (entry, blob_id, uploaded_files, uploaded_bytes) = upload_and_name(
        ctx,
        client,
        &cut,
        &list,
        &through,
        UploadOpts {
            first,
            cached_held: cached_held.as_ref(),
            existing_snap_seq,
            recovery: &recovery,
            attachments: &attachments.bytes,
        },
    )
    .await?;
    drop(cut);
    let report = record_published(
        ctx,
        &client.base,
        PublishedCut {
            entry,
            blob_id,
            list,
            through,
            uploaded_files: uploaded_files + attachments.seeded,
            uploaded_bytes: uploaded_bytes + attachments.seeded_bytes,
            capture_ms,
            upload_ms: elapsed_ms(uploading),
        },
    )?;
    sweep::mark_due(ctx, &client.base, report.seq);
    clear_unverified(ctx);
    Ok((report, true))
}
