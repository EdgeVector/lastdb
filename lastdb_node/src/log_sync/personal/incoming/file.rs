//! Fetch and validate the sealed file blob named by a remote direct record entry.

use std::path::PathBuf;

use mutation_log::{DataBody, EntryHeader};
use relay_protocol::{ErrorAnswer, ErrorCode};

use super::super::body::{Change, RecordFile};
use super::super::{files, Ctx};
use super::Cursor;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Outcome of fetching the sealed blob for a remote record write.
pub(super) enum FetchedFile {
    /// No external file needed, or downloaded to the returned temporary path.
    Ready(Option<PathBuf>),
    /// Member entry names a blob whose stored size permanently disagrees with the entry.
    InvalidEntry(&'static str),
    /// Member entry is live on the relay, but its blob returned 404 (may still be in upload repair).
    MissingBlob,
}

pub(super) fn invalid_file_reason(data: &DataBody, change: &Change) -> Option<&'static str> {
    let Change::Record(record) = change else {
        return None;
    };
    let RecordFile::Put(marker) = &record.file else {
        return None;
    };
    if data.file.is_none() {
        return Some("a record sets a file that its entry does not name");
    }
    if marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
        return Some("a record file exceeds the 32 MiB store value limit");
    }
    None
}

/// Fetch the sealed blob of the file a record write sets, into a file.
pub(super) async fn fetch(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &Cursor,
    header: &EntryHeader,
    data: &DataBody,
    change: &Change,
) -> Result<FetchedFile, String> {
    let Change::Record(record) = change else {
        return Ok(FetchedFile::Ready(None));
    };
    let RecordFile::Put(marker) = &record.file else {
        return Ok(FetchedFile::Ready(None));
    };
    let file = data
        .file
        .as_ref()
        .ok_or("a record sets a file that its entry does not name")?;
    let sha256 = file.sha256.to_hex();
    let dest = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR)
        .join(&sha256);
    if let Some(held) = cursor.spooled.as_deref() {
        // The spool keeps its file for the sender. The apply takes a copy, which it removes.
        let sealed = std::fs::read(held)
            .map_err(|error| format!("cannot read the file of a spool entry: {error}"))?;
        disk::write_private(&dest, &sealed)
            .map_err(|error| format!("cannot copy the file of a spool entry: {error}"))?;
        return Ok(FetchedFile::Ready(Some(dest)));
    }
    match client
        .blob_get(
            &ctx.database_id,
            &sha256,
            marker.size_bytes + files::ENVELOPE_OVERHEAD,
            &dest,
        )
        .await
    {
        Ok(()) => Ok(FetchedFile::Ready(Some(dest))),
        Err(error) => classify_fetch_error(ctx, client, cursor, header, error).await,
    }
}

async fn classify_fetch_error(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &Cursor,
    header: &EntryHeader,
    error: String,
) -> Result<FetchedFile, String> {
    if header.node_key == ctx.owner_key() {
        return Err(error);
    }
    if error.starts_with("blob.get size differs from its entry") {
        return Ok(FetchedFile::InvalidEntry(
            "a member's record file size does not match its entry",
        ));
    }
    if !is_missing_blob_404(&error) {
        return Err(error);
    }
    // Confirm the entry was not concurrently trimmed by a snapshot sweep (410). When the
    // entry is still live, defer only this member stream for the current turn instead of
    // permanently freezing it (an honest sender's `send_batch` repair upload may still be
    // in flight) or aborting sync for other streams.
    match client
        .read(
            &ctx.database_id,
            &cursor.reader.writer,
            Some(&cursor.reader.device),
            header.writer_seq,
            None,
            1,
        )
        .await
    {
        Ok((entries, _)) if !entries.is_empty() => Ok(FetchedFile::MissingBlob),
        Ok(_) => Err(error),
        Err(probe_err) => Err(probe_err),
    }
}

fn is_missing_blob_404(error: &str) -> bool {
    if !error.contains("HTTP 404") {
        return false;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|body| body.code == ErrorCode::NotFound)
}
