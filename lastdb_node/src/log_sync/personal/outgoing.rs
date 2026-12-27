//! Send the entries of the spool to the relay: the personal database's, those
//! of each shared database this node owns, and the proposals of each replica.
//!
//! A commit spools a signed entry and its sealed file together. After grant
//! checks, relays supporting named files get staged owned files and linked
//! files directly from the spool. The sender uploads before append, confirms
//! again after append to handle concurrent sweeps, then advances the head
//! and retires the acknowledged spool entries.
//!
//! An entry is the same bytes however often it is read, so a retry sends what
//! the first try sent, and the relay counts an entry it already holds as a
//! duplicate. What a crash leaves, by window:
//!
//! - Before the relay acknowledges: the spool position is old. The next turn
//!   sends the same entries.
//! - After the relay acknowledges, before the head row: the same. The relay
//!   answers with duplicates.
//! - After the head row, before the spool confirms: the head row is ahead of
//!   the spool position. The next turn sends the entries once more, the relay
//!   answers with duplicates, and the spool confirms.

mod boundary;
#[cfg(feature = "direct-r2-dev")]
pub(in crate::log_sync::personal) mod direct;
use std::sync::Arc;

use fold_db::storage::disk_backup::accepted::{
    Entry, EntryFile, Error as SpoolError, UploadIdentity, UploadPosition,
};
use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::SignedEntry;

use super::{apply, normalize_error, shared_send, Ctx};
use crate::host::cloud_sync::BlockedUploadStatus;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};
use crate::log_sync::send::{self, Transport};

/// The spool is read this many entries at a time.
const PAGE: u32 = relay_protocol::MAX_BATCH_U32;

/// The entries of one upload. A benchmark sets fewer, to make the small files of a slow writer.
fn page() -> u32 {
    #[cfg(feature = "sync-compare")]
    if let Some(entries) = std::env::var("LASTDB_COMPARE_PAGE")
        .ok()
        .and_then(|value| value.parse().ok())
    {
        return entries;
    }
    PAGE
}
/// A batch stops at [`relay_protocol::BATCH_BYTES`] of entries and files. The entries of a batch
/// go up as one segment, held in memory while it is written, and one spool confirmation covers the
/// batch.
const BATCH_BYTES: u64 = relay_protocol::BATCH_BYTES;

/// The entries of one send, with the spool range they cover and the files they name.
pub(super) struct Batch {
    /// The spool position before the batch.
    pub(super) after: u64,
    /// The spool position after the batch.
    pub(super) through: u64,
    /// The signed entries, in stream order.
    pub(super) entries: Vec<SignedEntry>,
    /// The sealed files that the entries name.
    pub(super) files: Vec<EntryFile>,
}

/// True for a database whose log segments this node may send: it sends its entries.
pub(super) fn owned(ctx: &Ctx<'_>) -> bool {
    ctx.may(mutation_log::Operation::DepositSegment)
}

/// Record a personal upload error before [`run`] starts (such as capture disabled or a blocked
/// first snapshot).
pub(super) fn record_pre_send_error(ctx: &Ctx<'_>, error: &str) {
    let message = normalize_error(error);
    let status = ctx.runtime.accepted_status();
    let oldest = oldest_blocked(status.head, status.acked, None, &message);
    ctx.host.cloud_sync.record_upload(
        &ctx.database_id,
        status.head,
        status.acked,
        Some(message),
        oldest,
        owned(ctx),
    );
}

/// Record a `list_streams` failure on `download`, and also mark `upload` when local writes are
/// waiting in the spool with no earlier upload error recorded yet.
pub(super) fn record_streams_error(ctx: &Ctx<'_>, error: &str) {
    let message = normalize_error(error);
    ctx.host
        .cloud_sync
        .record_download(&ctx.database_id, None, Some(message.clone()), owned(ctx));
    let status = ctx.runtime.accepted_status();
    if status.head > status.acked {
        ctx.host.cloud_sync.record_upload_if_unreported(
            &ctx.database_id,
            status.head,
            status.acked,
            message.clone(),
            BlockedUploadStatus {
                seq: status.acked + 1,
                time_ms: None,
                reason: message,
            },
            owned(ctx),
        );
    }
}

/// Send everything the spool holds. Reports the spool position and oldest blocked upload to the
/// status of the node.
pub(super) async fn run(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), String> {
    let result = drain(ctx, client, streams).await;
    let status = ctx.runtime.accepted_status();
    match result {
        Ok(()) => {
            ctx.host.cloud_sync.record_upload(
                &ctx.database_id,
                status.head,
                status.acked,
                None,
                None,
                owned(ctx),
            );
            Ok(())
        }
        Err((error, first)) => {
            let message = normalize_error(&error);
            let oldest = oldest_blocked(status.head, status.acked, first, &message);
            ctx.host.cloud_sync.record_upload(
                &ctx.database_id,
                status.head,
                status.acked,
                Some(message),
                oldest,
                owned(ctx),
            );
            Err(error)
        }
    }
}

fn oldest_blocked(
    head: u64,
    acked: u64,
    first: Option<(u64, Option<u64>)>,
    reason: &str,
) -> Option<BlockedUploadStatus> {
    if let Some((seq, time)) = first {
        return Some(BlockedUploadStatus {
            seq,
            time_ms: time,
            reason: reason.to_owned(),
        });
    }
    (head > acked).then(|| BlockedUploadStatus {
        seq: acked + 1,
        time_ms: None,
        reason: reason.to_owned(),
    })
}

async fn drain(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), (String, Option<(u64, Option<u64>)>)> {
    if !ctx.runtime.captures_accepted() {
        return Err((
            "local capture is off: the node must restart with a relay configured".into(),
            None,
        ));
    }
    let mut creation_known = streams
        .iter()
        .any(|stream| stream.is(&ctx.owner_hex, &ctx.creation_device_hex));
    let mut relay_head = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    while let Some(batch) = next_batch(ctx, streams).await? {
        let first = batch
            .entries
            .first()
            .map(|entry| (entry.header().seq, Some(entry.header().time_ms)));
        let batch = boundary::resume_or_save(ctx, client, batch)
            .await
            .map_err(|err| (err, first))?;
        finish(ctx, client, &batch, &mut creation_known, &mut relay_head)
            .await
            .map_err(|err| (err, first))?;
    }
    Ok(())
}

/// Run blocking spool work off the async threads.
async fn blocking<T: Send + 'static>(
    ctx: &Ctx<'_>,
    work: impl FnOnce(&PackRuntime, &UploadIdentity) -> Result<T, SpoolError> + Send + 'static,
) -> Result<T, String> {
    let runtime = Arc::clone(&ctx.runtime);
    let identity = Arc::clone(&ctx.upload);
    tokio::task::spawn_blocking(move || work(runtime.as_ref(), identity.as_ref()))
        .await
        .map_err(|_| "the local upload queue worker stopped".to_owned())?
        .map_err(|error| format!("the local upload queue failed: {error:?}"))
}

/// The confirmed position of this device. A device with none starts at zero.
async fn position(ctx: &Ctx<'_>) -> Result<UploadPosition, String> {
    let found = blocking(ctx, |runtime, identity| {
        runtime.accepted_upload_position(identity)
    })
    .await?;
    if let Some(found) = found {
        return Ok(found);
    }
    // No upload was recorded yet. The spool starts at the head of this device's chain, which an
    // earlier spool already sent (zero for a new home), so the stream continues from there.
    let start = ctx.runtime.accepted_status().acked;
    let first = UploadPosition {
        seq: start,
        spool_through: start,
    };
    confirm(ctx, start, first).await?;
    Ok(first)
}

/// Record an upload position in the spool, and retire the entries it covers.
async fn confirm(ctx: &Ctx<'_>, after: u64, position: UploadPosition) -> Result<(), String> {
    ctx.runtime
        .confirm_accepted_upload(&ctx.upload, after, position)
        .await
        .map_err(|error| format!("the local upload queue failed: {error:?}"))
}

/// The next entries of the spool, as many as fit in a batch. `None` when the spool is empty.
async fn next_batch(
    ctx: &Ctx<'_>,
    streams: &[RelayStream],
) -> Result<Option<Batch>, (String, Option<(u64, Option<u64>)>)> {
    let position = position(ctx).await.map_err(|err| (err, None))?;
    if position.seq != position.spool_through {
        return Err((
            "the spool and the stream of this device number a write differently".into(),
            None,
        ));
    }
    let status = ctx.runtime.accepted_status();
    if status.gap {
        return Err(("local capture has a gap".into(), None));
    }
    // The relay may hold entries past the confirmed position: a turn that ended
    // between the relay's answer and the confirmation sends them again. It can
    // never hold more than this device has made.
    let relay_head = streams
        .iter()
        .find(|stream| stream.is(&ctx.node_hex, &ctx.device_hex))
        .map_or(0, |stream| stream.head_seq);
    if relay_head > status.head {
        return Err((
            "the relay holds entries of this device that the device did not make".into(),
            None,
        ));
    }
    let after = position.spool_through;
    let page = blocking(ctx, move |runtime, _| {
        runtime.accepted_prefix(after, page())
    })
    .await
    .map_err(|err| (err, None))?;
    if page.items.is_empty() {
        return Ok(None);
    }
    let held = ctx
        .own_head()
        .await
        .map_err(|err| (err, None))?
        .map_or(0, |head| head.seq);
    if held < position.seq {
        return Err((
            "the own stream head is behind the spool position".into(),
            None,
        ));
    }
    let mut batch = Batch {
        after,
        through: after,
        entries: Vec::new(),
        files: Vec::new(),
    };
    let mut bytes = 0u64;
    for item in page.items {
        let extras: u64 = item.extra_files.iter().map(|f| f.bytes).sum();
        let weight =
            item.signed.len() as u64 + item.file.as_ref().map_or(0, |file| file.bytes) + extras;
        if !batch.entries.is_empty() && bytes.saturating_add(weight) > BATCH_BYTES {
            break;
        }
        bytes = bytes.saturating_add(weight);
        let seq = item.sequence;
        batch.through = seq;
        let (entry, files) = signed_entry(ctx, item).map_err(|err| (err, Some((seq, None))))?;
        batch.entries.push(entry);
        batch.files.extend(files);
    }
    Ok(Some(batch))
}

/// The signed entry of a spool entry, and its files. The entry must be the one
/// this device signed at that position, and name the file the spool holds.
fn signed_entry(ctx: &Ctx<'_>, item: Entry) -> Result<(SignedEntry, Vec<EntryFile>), String> {
    const BAD: &str = "a spool entry is not a signed entry of this device";
    let entry = mutation_log::SignedEntry::from_frame(&item.signed).map_err(|_| BAD.to_owned())?;
    let header = entry.header();
    if header.database_id != ctx.database
        || header.seq != item.sequence
        || header.signer != ctx.identity.signer
        || header.stream != ctx.identity.stream
    {
        return Err(BAD.into());
    }
    let named = match &entry {
        SignedEntry::Data { body, .. } => body.file.as_ref().map(mutation_log::Hex32::to_hex),
        _ => None,
    };
    if named != item.file.as_ref().map(|file| file.sha256.clone()) {
        return Err("a spool entry names another file than the spool holds".into());
    }
    let mut files = Vec::new();
    if let Some(file) = item.file {
        files.push(file);
    }
    files.extend(item.extra_files);
    Ok((entry, files))
}

/// Send one batch, move the own head row to its last entry, and retire it from the spool.
async fn finish(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    batch: &Batch,
    creation_known: &mut bool,
    relay_head: &mut u64,
) -> Result<(), String> {
    if !*creation_known {
        // Only the key that signed the creation may deposit it.
        if !ctx.may(mutation_log::Operation::Deposit(&ctx.creation_entry)) {
            return Err("the relay has no verified owner creation".into());
        }
        let stored = client
            .append(&ctx.database_id, std::slice::from_ref(&ctx.creation_entry))
            .await?;
        send::expect_all(stored, 1)?;
        super::account::label(ctx, client).await;
        *creation_known = true;
    }
    let owner = ctx.may(mutation_log::Operation::DepositSegment);
    let member_segments = !owner && client.uses_hosted_log_put();
    if member_segments {
        shared_send::authorize_segments(ctx, &batch.entries).await?;
    }
    let sources = super::attachment_name::stage(ctx, batch, client.uses_named_files()).await?;
    let files: Vec<_> = sources.iter().map(|source| source.upload()).collect();
    let confirmed = send::send_batch(
        client,
        &ctx.database_id,
        &batch.entries,
        &files,
        if owner || member_segments {
            Transport::SegmentAfter(*relay_head)
        } else {
            Transport::Inline
        },
    )
    .await?;
    if !confirmed.is_empty() || (owner && !sources.is_empty()) {
        super::attachment_cache::sent(ctx, batch, &sources, confirmed).await?;
    }
    let last = batch.entries.last().ok_or("a batch holds no entry")?;
    *relay_head = (*relay_head).max(last.header().seq);
    commit_head(ctx, last).await?;
    let position = UploadPosition {
        seq: last.header().seq,
        spool_through: batch.through,
    };
    confirm(ctx, batch.after, position).await
}

/// Move the own head row to an entry the relay acknowledged. It repeats safely.
async fn commit_head(ctx: &Ctx<'_>, last: &SignedEntry) -> Result<(), String> {
    let header = last.header();
    if ctx
        .own_head()
        .await?
        .is_some_and(|held| held.seq >= header.seq)
    {
        return Ok(());
    }
    let hash = last.id();
    ctx.store
        .mutation_manager()
        .set_replay_stream_head(&ctx.own_stream, &apply::head_of(header, &hash))
        .await
        .map_err(|error| format!("the own stream head could not be written: {error}"))
}
