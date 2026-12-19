//! The routes' handling of log segments: `log.append` of a segment, and what `log.read` adds to
//! the segments it returns (`docs/designs/relay-protocol.md`, "Log segments").

use std::collections::BTreeMap;

use axum::Json;
use mutation_log::{DatabaseId, NodeKey, Operation, SignedEntry};
use relay_protocol::{error_fields, LogAppendAnswer, ReadItem, SegmentAppend, SegmentRef};

use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::grant_index::GrantIndex;
use crate::handlers::{check_member_time, AppState};
use crate::presign;
use crate::segment::{Appended, StoredLogItem};
use crate::store::now_ms;

/// `log.append` of a segment: owner segments, or validated member data/proposal segments, in
/// order, naming a committed blob.
pub(crate) async fn append_segment(
    state: &AppState,
    db: &DatabaseId,
    caller: &NodeKey,
    segment: &SegmentAppend,
) -> ApiResult<Json<LogAppendAnswer>> {
    segment.check(state.max_blob_bytes)?;
    // The locks that `blob.drop` holds for its whole call, taken in its order, so the blob stays
    // until the item is stored, and the item is stored before the drop compares the heads.
    let _blob_guard = state.blob_lock.lock().await;
    let grants = state.grants.lock().await;
    let db_hex = db.to_hex();
    let signer_hex = caller.to_hex();
    if gate::admit(&grants, db, caller, Operation::DepositSegment).is_err() {
        if gate::admit(&grants, db, caller, Operation::WriteDirect).is_err() {
            gate::admit(&grants, db, caller, Operation::Propose)?;
        }
        let head = state
            .store
            .heads
            .head_seq(&db_hex, &signer_hex, &segment.stream)
            .unwrap_or(0);
        let floor = state
            .store
            .heads
            .floor(&db_hex, &signer_hex, &segment.stream);
        if head < segment.last_seq && floor < segment.last_seq {
            verify_member_segment(state, &grants, db, &db_hex, caller, segment).await?;
        }
    }
    let appended = state
        .store
        .append_segment(&db_hex, &signer_hex, segment)
        .await?;
    drop(grants);
    Ok(Json(LogAppendAnswer {
        stored: segment.count(),
        duplicate: matches!(appended, Appended::Duplicate),
    }))
}

async fn verify_member_segment(
    state: &AppState,
    grants: &GrantIndex,
    db: &DatabaseId,
    db_hex: &str,
    caller: &NodeKey,
    segment: &SegmentAppend,
) -> ApiResult<()> {
    let (bytes, path) = state
        .store
        .blob_meta(db_hex, &segment.blob_id)
        .await
        .map_err(|_| ApiError::not_found(error_fields::SEGMENT_SHA256))?;
    if bytes != segment.bytes {
        return Err(ApiError::not_found(error_fields::SEGMENT_SHA256));
    }
    let raw = tokio::fs::read(&path)
        .await
        .map_err(|_| ApiError::not_found(error_fields::SEGMENT_SHA256))?;
    let frames = relay_protocol::segment_frames(&raw)
        .ok_or_else(|| ApiError::invalid(error_fields::ENTRIES))?;
    let entries = frames
        .into_iter()
        .map(SignedEntry::from_frame)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ApiError::invalid(error_fields::ENTRIES))?;
    let validated = relay_protocol::validate_data_segment(db_hex, &entries, false)
        .map_err(ApiError::invalid)?;
    let first = entries
        .first()
        .ok_or_else(|| ApiError::invalid(error_fields::ENTRIES))?;
    let last = entries
        .last()
        .ok_or_else(|| ApiError::invalid(error_fields::ENTRIES))?;
    if first.header().signer != *caller
        || first.header().stream.to_hex() != segment.stream
        || first.header().seq != segment.first_seq
        || last.header().seq != segment.last_seq
        || last.id().to_hex() != segment.last_entry_id
    {
        return Err(ApiError::invalid(error_fields::SEGMENT));
    }
    for entry in &entries {
        gate::admit(grants, db, caller, Operation::Deposit(entry))?;
    }
    check_member_time(grants.creation(db), caller, &entries)?;
    for file in &validated.files {
        if !state.store.record_file_exists(db_hex, &file.to_hex()).await {
            return Err(ApiError::not_found(error_fields::ENTRIES_FILE));
        }
    }
    Ok(())
}

/// The stored items of a read as the answer carries them: an entry as stored, and a segment with
/// the presigned URL of its blob, as `blob.get` answers it.
pub(crate) fn read_items(
    state: &AppState,
    origin: &str,
    database_id: &str,
    stored: Vec<StoredLogItem>,
) -> ApiResult<Vec<ReadItem>> {
    stored
        .into_iter()
        .map(|item| read_item(state, origin, database_id, item))
        .collect()
}

fn read_item(
    state: &AppState,
    origin: &str,
    database_id: &str,
    item: StoredLogItem,
) -> ApiResult<ReadItem> {
    match item {
        StoredLogItem::Entry(entry) => Ok(ReadItem::Entry { entry }),
        StoredLogItem::Segment { segment: stored } => {
            if !state
                .store
                .blob_exists(database_id, &stored.blob_id, stored.bytes)
            {
                return Err(ApiError::not_found(error_fields::SEGMENT_SHA256));
            }
            let (url, expires_at_ms) = presign::make_get_url(
                origin,
                &state.secret,
                database_id,
                &stored.blob_id,
                now_ms(),
            );
            Ok(ReadItem::Segment {
                segment: SegmentRef {
                    signer: stored.signer,
                    stream: stored.stream,
                    first_seq: stored.first_seq,
                    last_seq: stored.last_seq,
                    last_entry_id: stored.last_entry_id,
                    blob_id: stored.blob_id,
                    bytes: stored.bytes,
                    url,
                    headers: BTreeMap::new(),
                    expires_at_ms,
                },
            })
        }
    }
}

/// The entries the items of a read hold: one for an entry, every entry of a segment.
pub(crate) fn entries_held(items: &[ReadItem]) -> usize {
    items
        .iter()
        .map(|item| match item {
            ReadItem::Segment { segment } => (segment.last_seq - segment.first_seq + 1) as usize,
            ReadItem::Entry { .. } => 1,
            ReadItem::Unknown => 0,
        })
        .sum()
}
