//! Read the signed entries and sealed files of the spool in batches, and retire what was sent.
//!
//! A commit spools a signed entry and its sealed file together. An entry is the same bytes
//! however often it is read, so a retry sends what the first try sent. The head row moves before
//! the spool confirms, and a crash between the two repeats both safely.

pub(in crate::log_sync::personal) mod direct;

use std::sync::Arc;

use fold_db::storage::disk_backup::accepted::{
    Entry, EntryFile, Error as SpoolError, UploadIdentity, UploadPosition,
};
use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::SignedEntry;

use super::{apply, Ctx};

/// The spool is read this many entries at a time.
const PAGE: u32 = relay_protocol::MAX_BATCH_U32;
/// A batch stops at [`relay_protocol::BATCH_BYTES`] of entries and files, and one spool
/// confirmation covers it.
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

/// True for a database whose log this node may write.
pub(super) fn owned(ctx: &Ctx<'_>) -> bool {
    ctx.may(mutation_log::Operation::DepositSegment)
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
pub(super) async fn next_batch(ctx: &Ctx<'_>) -> Result<Option<Batch>, String> {
    let position = position(ctx).await?;
    if position.seq != position.spool_through {
        return Err("the spool and the stream of this device number a write differently".into());
    }
    let held = ctx.own_head().await?.map_or(0, |head| head.seq);
    if held < position.seq && ctx.runtime.accepted_status().head > position.spool_through {
        return Err("the own stream head is behind the spool position".into());
    }
    batch_after(ctx, position.spool_through).await
}

/// The entries of the spool that follow `after`, as many as fit in a batch.
async fn batch_after(ctx: &Ctx<'_>, after: u64) -> Result<Option<Batch>, String> {
    if ctx.runtime.accepted_status().gap {
        return Err("local capture has a gap".into());
    }
    let page = blocking(ctx, move |runtime, _| runtime.accepted_prefix(after, PAGE)).await?;
    if page.items.is_empty() {
        return Ok(None);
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
        let (entry, files) = signed_entry(ctx, item)?;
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

/// Move the own head row to an entry that was sent. It repeats safely.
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
