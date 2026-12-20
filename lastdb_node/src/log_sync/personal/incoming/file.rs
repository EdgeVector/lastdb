//! Fetch and validate the sealed file blob named by a remote direct record entry.

use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::{ReplayAttachmentSlots, ReplayStamp};
use fold_db::schema::types::{Mutation, SchemaError};
use mutation_log::{DataBody, EntryHeader, SealOpener};
use relay_protocol::{ErrorAnswer, ErrorCode};
use zeroize::Zeroizing;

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
    client: Option<&RelayClient>,
    cursor: &Cursor,
    header: &EntryHeader,
    data: &DataBody,
    change: &mut Change,
) -> Result<FetchedFile, ReadFailure> {
    let Change::Record(record) = change else {
        return Ok(FetchedFile::Ready(None));
    };
    let RecordFile::Put(marker) = &record.file else {
        return Ok(FetchedFile::Ready(None));
    };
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
        if header.signer == ctx.owner_key() {
            // An owner's authenticated reference needs no file transfer during replay.
            if let Err(error) = client
                .check_attachment(&ctx.database_id, &sha256, bytes)
                .await
            {
                return classify_fetch_error(ctx, client, cursor, header, error).await;
            }
        } else {
            // A member cannot displace a working file with a bad reference. Verify once
            // in memory before allowing the record to replace the current version.
            let sealed = match client
                .blob_get_bytes(&ctx.database_id, &sha256, bytes)
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    return classify_fetch_error(ctx, client, cursor, header, error).await
                }
            };
            let Some(plain) = ctx.sealer.open(header, &sealed) else {
                return Ok(FetchedFile::InvalidEntry(
                    "a record file blob does not open",
                ));
            };
            if !files::is_file_of(&Zeroizing::new(plain), marker) {
                return Ok(FetchedFile::InvalidEntry(
                    "the file of a record does not match its entry",
                ));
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
