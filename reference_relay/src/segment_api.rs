//! The routes' handling of log segments: `log.append` of a segment, and what `log.read` adds to
//! the segments it returns (`docs/designs/relay-protocol.md`, "Log segments").

use std::collections::BTreeMap;

use axum::Json;
use mutation_log::{DatabaseId, NodeKey, Operation};
use relay_protocol::{error_fields, LogAppendAnswer, ReadItem, SegmentAppend, SegmentRef};

use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::AppState;
use crate::presign;
use crate::segment::{Appended, StoredLogItem};
use crate::store::now_ms;

/// `log.append` of a segment: only the owner, in order, naming a committed blob.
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
    gate::admit(&grants, db, caller, Operation::DepositSegment)?;
    let appended = state
        .store
        .append_segment(&db.to_hex(), &caller.to_hex(), segment)
        .await?;
    drop(grants);
    Ok(Json(LogAppendAnswer {
        stored: segment.count(),
        duplicate: matches!(appended, Appended::Duplicate),
    }))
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
