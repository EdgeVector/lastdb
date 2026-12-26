//! Check signed file references during replay. Only legacy relays need a file copy.

use std::collections::HashSet;
use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::{ReplayAttachmentSlots, ReplayStamp};
use fold_db::schema::types::{Mutation, SchemaError};
use futures::{FutureExt, StreamExt};
use mutation_log::{DataBody, EntryHeader, SealOpener, SignedEntry, StreamKind};
use relay_protocol::{ErrorAnswer, ErrorCode};

use super::super::apply;
use super::super::body::{Change, RecordFile};
use super::super::{files, Ctx};
use super::gap::{Gap, ReadFailure};
use super::{Cursor, StreamReader};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// Pre-fetch disposition of a remote direct entry before downloading any record file blob.
pub(super) enum PreFetch {
    /// Proceed to fetch any record file blob and apply the entry.
    Proceed,
    /// Entry is superseded or targets a dropped schema; advance head without fetching the blob.
    Skip,
    /// Member record targets a schema not yet present locally; defer without fetching the blob.
    MissingSchema,
}

/// Check whether a remote record entry is superseded, targets a dropped schema, or targets a
/// missing schema BEFORE downloading a potentially 32 MiB blob or running decrypt/re-seal crypto.
pub(super) async fn pre_fetch(
    ctx: &Ctx<'_>,
    header: &EntryHeader,
    change: &Change,
    earlier_paused: bool,
) -> Result<PreFetch, String> {
    let Change::Record(record) = change else {
        return Ok(PreFetch::Proceed);
    };
    let stamp = apply::stamp_of(header);
    let slots = ReplayAttachmentSlots {
        file: !matches!(record.file, RecordFile::Keep),
        inline: record.inline.is_some(),
    };
    if matches!(record.file, RecordFile::Put(_))
        && (!record.mutation.missing_notice || header.signer == ctx.owner_key())
        && is_superseded(ctx, &record.mutation, &stamp, slots).await?
    {
        return Ok(PreFetch::Skip);
    }
    let schema = &record.mutation.schema_name;
    ctx.store
        .schema_manager()
        .ensure_unblocked(schema)
        .await
        .map_err(|error| {
            apply::failed("a record of another device could not be applied", &error)
        })?;
    if schema_present(ctx, schema).await? {
        return Ok(PreFetch::Proceed);
    }
    // Schema is not installed. Skip when `stamp <= drop_winner`, or when genuinely dropped with
    // no earlier paused stream in this pass; otherwise wait for a paused stream or missing schema.
    let manager = ctx.store.mutation_manager();
    let dropped = manager
        .in_replay_read_scope(manager.is_replay_schema_dropped_at(schema, &stamp, !earlier_paused))
        .await
        .map_err(|error| {
            apply::failed("a record of another device could not be checked", &error)
        })?;
    if dropped {
        return Ok(PreFetch::Skip);
    }
    // Re-check in case a concurrent local declaration installed the schema while checking drops.
    if schema_present(ctx, schema).await? {
        return Ok(PreFetch::Proceed);
    }
    if header.signer == ctx.owner_key() && !earlier_paused {
        Err(apply::failed(
            "a record of another device could not be applied",
            &SchemaError::InvalidData(format!("Schema '{schema}' not found")),
        ))
    } else {
        Ok(PreFetch::MissingSchema)
    }
}

async fn is_superseded(
    ctx: &Ctx<'_>,
    mutation: &Mutation,
    stamp: &ReplayStamp,
    slots: ReplayAttachmentSlots,
) -> Result<bool, String> {
    ctx.store
        .mutation_manager()
        .is_replay_record_superseded(mutation, stamp, slots)
        .await
        .map_err(|error| apply::failed("a record of another device could not be checked", &error))
}

async fn schema_present(ctx: &Ctx<'_>, schema: &str) -> Result<bool, String> {
    ctx.store
        .schema_manager()
        .resolve_schema(schema)
        .await
        .map(|found| found.is_some())
        .map_err(|error| apply::failed("a record of another device could not be applied", &error))
}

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
    let max = disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES;
    if let RecordFile::Missing(marker) = &record.file {
        return (data.file.is_some()
            || !marker.missing
            || !marker.has_valid_hash()
            || marker.size_bytes > max)
            .then_some("an unavailable file must have a valid marker and no upload");
    }
    let RecordFile::Put(marker) = &record.file else {
        return None;
    };
    if marker.missing || !marker.has_valid_hash() {
        return Some("a record file marker is invalid");
    }
    if data.file.is_none() {
        return Some("a record sets a file that its entry does not name");
    }
    // A single-blob upload still cannot exceed one run value. Chunked transfers
    // carry a small sealed manifest as `data.file` and are admitted by size here;
    // apply installs the CAS chunk rows from the transfer. This build always
    // reads a well-formed chunk map; only writing new chunked files is flagged.
    if marker.size_bytes > max {
        return Some("a record file exceeds the chunked store limit");
    }
    let chunked = record.chunks.as_ref().is_some_and(|map| {
        map.is_well_formed(marker.size_bytes) && record.transfer_blobs.is_some()
    });
    if !chunked && marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
        return Some("a record file exceeds the 32 MiB store value limit");
    }
    if chunked && record.transfer_blobs.as_ref().is_none_or(|b| b.len() < 2) {
        return Some("a chunked transfer lists inconsistent blob digests");
    }
    None
}

/// The files, by digest and sealed length, that the relay said it holds.
pub(super) type Checked = HashSet<(String, u64)>;

/// Files asked for at once by [`check_ahead`].
const CHECKS: usize = 16;

/// Ask the relay about the files of `entry` and of the entries read after it together, so that
/// [`fetch`] does not wait for one answer after another. Only a file the relay holds with the
/// length of its entry is kept. Any other answer is dropped, and [`fetch`] asks again and decides
/// at the entry itself. Nothing is applied here, and the entry is verified as always.
pub(super) async fn check_ahead(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cursor: &mut Cursor,
    entry: &SignedEntry,
) {
    if !client.uses_named_files() {
        return;
    }
    let Some(first) = named_file(ctx, entry) else {
        return;
    };
    if cursor.checked.contains(&first) {
        return;
    }
    let mut ahead = Checked::from([first]);
    ahead.extend(
        cursor
            .reader
            .peek_batch(relay_protocol::MAX_BATCH, |_| true)
            .iter()
            .filter_map(|entry| named_file(ctx, entry)),
    );
    // Made and boxed before the stream: see `RelayClient::read_page`.
    let asks: Vec<_> = ahead
        .into_iter()
        .map(|file| check_one(client, &ctx.database_id, file).boxed())
        .collect();
    let answers: Vec<Option<(String, u64)>> = futures::stream::iter(asks)
        .buffer_unordered(CHECKS)
        .collect()
        .await;
    cursor.checked = answers.into_iter().flatten().collect();
}

async fn check_one(
    client: &RelayClient,
    database_id: &str,
    file: (String, u64),
) -> Option<(String, u64)> {
    client
        .check_attachment(database_id, &file.0, file.1)
        .await
        .is_ok()
        .then_some(file)
}

/// The single file a direct record write sets, by digest and sealed length.
fn named_file(ctx: &Ctx<'_>, entry: &SignedEntry) -> Option<(String, u64)> {
    let SignedEntry::Data { header, body, .. } = entry else {
        return None;
    };
    let file = body.file.as_ref()?;
    if body.stream != StreamKind::Direct {
        return None;
    }
    let plain = ctx.sealer.open(header, &body.payload)?;
    let accepted = super::super::body::parse(&plain).ok()?;
    let change = super::super::body::classify(&accepted).ok()?;
    if invalid_file_reason(body, &change).is_some() {
        return None;
    }
    let Change::Record(record) = change else {
        return None;
    };
    let RecordFile::Put(marker) = &record.file else {
        return None;
    };
    record
        .chunks
        .is_none()
        .then(|| (file.to_hex(), marker.size_bytes + files::ENVELOPE_OVERHEAD))
}

/// Verify the reference before accepting the record. A signed entry alone is insufficient.
pub(super) async fn fetch(
    ctx: &Ctx<'_>,
    client: Option<&RelayClient>,
    cursor: &Cursor,
    header: &EntryHeader,
    data: &DataBody,
    change: &mut Change,
) -> Result<FetchedFile, ReadFailure> {
    let Change::Record(record) = change else {
        return Ok(FetchedFile::Ready(None));
    };
    if record.mutation.missing_notice && header.signer != ctx.owner_key() {
        return Ok(FetchedFile::InvalidEntry(
            "only the owner can change file availability",
        ));
    }
    let RecordFile::Put(marker) = &record.file else {
        return Ok(FetchedFile::Ready(None));
    };
    if record.chunks.is_some() {
        let client = client
            .ok_or_else(|| "direct R2 apply has no relay for external record files".to_owned())?;
        // Chunked transfers always download by digest (manifest + envelopes),
        // including on named-file relays: the private name covers only the
        // sealed manifest; chunk envelopes have no private name.
        return super::chunked_fetch::fetch(ctx, client, cursor, header, data, change).await;
    }
    let file = data
        .file
        .as_ref()
        .ok_or_else(|| "a record sets a file that its entry does not name".to_owned())?;
    let sha256 = file.to_hex();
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
    let client = client
        .ok_or_else(|| "direct R2 apply has no relay for external record files".to_owned())?;
    if client.uses_named_files() {
        let bytes = marker.size_bytes + files::ENVELOPE_OVERHEAD;
        // For every admitted writer check the relay binding and length here.
        // The explicit read checks the encrypted bytes, then the signed plaintext digest.
        if !cursor.checked.contains(&(sha256.clone(), bytes)) {
            if let Err(error) = client
                .check_attachment(&ctx.database_id, &sha256, bytes)
                .await
            {
                return classify_fetch_error(ctx, client, cursor, header, error).await;
            }
        }
        super::super::attachment_links::defer(ctx, header, record, sha256, bytes).await?;
        return Ok(FetchedFile::Ready(None));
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
) -> Result<FetchedFile, ReadFailure> {
    let owner = header.signer == ctx.owner_key();
    if !owner && error.starts_with("blob.get size differs from its entry") {
        return Ok(FetchedFile::InvalidEntry(
            "a member's record file size does not match its entry",
        ));
    }
    if !is_missing_blob_404(&error) {
        return Err(ReadFailure::Other(error));
    }
    // The attachment alone cannot establish a gap. Recheck the log at the
    // entry being applied, not the reader's position after a buffered page.
    let mut probe = StreamReader::new(
        &cursor.reader.writer,
        &cursor.reader.device,
        header.seq,
        Some(
            cursor
                .reader
                .listed_head()
                .unwrap_or(header.seq)
                .max(header.seq),
        ),
    );
    if let Err(missing) = probe.fill_page(&ctx.database_id, client, 1).await {
        return Err(ReadFailure::Missing(Gap::from_read(&probe, missing)?));
    }
    if owner {
        return Err(ReadFailure::Other(error));
    }
    // A live member entry can still be waiting on upload repair.
    Ok(FetchedFile::MissingBlob)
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

/// Remove any temporary or leftover incoming blob files and `recover-snap-*` directories
/// from an interrupted turn.
pub(super) fn clear_orphaned_incoming(ctx: &Ctx<'_>) {
    let dir = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR);
    super::chunked_fetch::expire(&dir);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_file() {
            let _ = disk::remove_private(&entry.path());
        } else if kind.is_dir()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("recover-snap-"))
        {
            let _ = super::super::snapshot_manifest::remove_tree(&entry.path());
        }
    }
}
