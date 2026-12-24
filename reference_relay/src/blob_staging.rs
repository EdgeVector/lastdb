//! Snapshot staging stand-in for local proofs (`--snapshot-staging`).
//!
//! Marks are persisted and drained after a later snapshot replaces the fenced
//! cut. Ordinary `blob/drop` leaves marked digests in place so a client that
//! already settled usage at swap does not lose the files before drain.
//! The local stand-in has no 24h retire grace: drain runs on the next
//! `blob/list` once the snapshot stream head is past the marked fence.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::body::Bytes;
use axum::response::{IntoResponse, Response};
use axum::Json;
use mutation_log::{Operation, SNAPSHOT_STREAM};
use relay_protocol::snapshot_staging::{MarkRetireAnswer, Request as StagingRequest, MARK_BATCH};
use relay_protocol::{error_fields, BlobDropRequest};
use serde::{Deserialize, Serialize};
use tokio::fs;

use crate::auth::Caller;
use crate::blob_sweep::collect_fence_tokens;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_body, AppState};
use crate::store::atomic_write;
use crate::trim::{snapshot_entry, SnapshotName};

const MARKS_FILE: &str = "retire-marks.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireMarks {
    snapshot_stream: String,
    snapshot_seq: u64,
    digests: Vec<String>,
    retire_bytes: u64,
}

/// Try the mark-retire envelope. `None` means the body is an ordinary drop.
pub(crate) async fn try_mark_retire(
    state: &Arc<AppState>,
    verified: &Caller,
    body: &Bytes,
) -> Option<ApiResult<Response>> {
    let Ok(envelope) = parse_body::<StagingRequest>(body) else {
        return None;
    };
    Some(
        mark_retire(state, verified, envelope)
            .await
            .map(|answer| Json(answer).into_response()),
    )
}

async fn mark_retire(
    state: &AppState,
    verified: &Caller,
    envelope: StagingRequest,
) -> ApiResult<MarkRetireAnswer> {
    if !state.snapshot_staging {
        return Err(ApiError::not_found("http.route"));
    }
    verified.check_database(&envelope.database_id)?;
    let mark = envelope
        .as_mark_retire()
        .ok_or_else(|| ApiError::invalid(error_fields::BODY))?;
    if mark.blob_id.is_empty() || mark.blob_id.len() > MARK_BATCH {
        return Err(ApiError::invalid(error_fields::BLOB_ID));
    }
    let drop_req = BlobDropRequest {
        database_id: envelope.database_id.clone(),
        snapshot: mark.snapshot.clone(),
        heads: mark.heads.clone(),
        blob_id: mark.blob_id.clone(),
    };
    let writer = verified.signer.to_hex();
    drop_req.check(&writer)?;
    let db = gate::parse_id(&envelope.database_id, error_fields::DATABASE_ID)?;
    let _trim_guard = state.trim_lock.lock().await;
    let _blob_guard = state.blob_lock.lock().await;
    let grants = state.grants.lock().await;
    gate::admit(&grants, &db, &verified.signer, Operation::BlobDrop)?;
    let fence_members = grants.grants(&db).is_some_and(|grants| {
        grants.has_writer()
            || (state.hosted_log_put
                && grants
                    .members()
                    .any(|(_, role)| matches!(role, mutation_log::Role::Submit)))
    });
    let tokens = collect_fence_tokens(&state.store, &drop_req, &writer, fence_members)?;
    let snapshot = snapshot_entry(
        &state.store,
        &SnapshotName {
            database_id: &envelope.database_id,
            stream: &mark.snapshot.stream,
            seq: mark.snapshot.seq,
        },
        &writer,
    )
    .await
    .map_err(|_| ApiError::invalid(error_fields::SNAPSHOT))?;
    if mark.blob_id.contains(&snapshot.manifest_blob_id.to_hex()) {
        return Err(ApiError::invalid(error_fields::BLOB_ID));
    }
    for (at, field, token) in tokens {
        let current =
            state
                .store
                .heads
                .token(&envelope.database_id, at.signer_or(&writer), &at.stream);
        if current != Some(token) {
            return Err(ApiError::heads_moved(field));
        }
    }
    persist_marks(
        state,
        &envelope.database_id,
        &mark.snapshot.stream,
        mark.snapshot.seq,
        &mark.blob_id,
    )
    .await
}

async fn persist_marks(
    state: &AppState,
    database_id: &str,
    snapshot_stream: &str,
    snapshot_seq: u64,
    blob_id: &[String],
) -> ApiResult<MarkRetireAnswer> {
    let held: BTreeMap<_, _> = state
        .store
        .blobs_of(database_id)
        .await?
        .into_iter()
        .collect();
    let mut known = load_marks(state, database_id)
        .await?
        .unwrap_or(RetireMarks {
            snapshot_stream: snapshot_stream.to_owned(),
            snapshot_seq,
            digests: Vec::new(),
            retire_bytes: 0,
        });
    if known.snapshot_seq != snapshot_seq || known.snapshot_stream != snapshot_stream {
        return Err(ApiError::conflict("snapshot.staging"));
    }
    let already: BTreeSet<_> = known.digests.iter().cloned().collect();
    let mut marked = 0u64;
    let mut marked_bytes = 0u64;
    let mut skipped = 0u64;
    for digest in blob_id {
        match held.get(digest) {
            Some(&bytes) if !already.contains(digest) => {
                known.digests.push(digest.clone());
                marked += 1;
                marked_bytes = marked_bytes.saturating_add(bytes);
                known.retire_bytes = known.retire_bytes.saturating_add(bytes);
            }
            _ => skipped += 1,
        }
    }
    known.digests.sort();
    known.digests.dedup();
    save_marks(state, database_id, &known).await?;
    Ok(MarkRetireAnswer {
        marked,
        marked_bytes,
        skipped,
        retire_bytes: known.retire_bytes,
        staged_bytes: 0,
    })
}

/// True when `blob_id` is marked for later drain.
pub(crate) async fn is_marked(
    state: &AppState,
    database_id: &str,
    blob_id: &str,
) -> ApiResult<bool> {
    Ok(load_marks(state, database_id)
        .await?
        .is_some_and(|marks| marks.digests.iter().any(|digest| digest == blob_id)))
}

/// Drop marked blobs once a later snapshot has replaced the fenced cut.
pub(crate) async fn drain_replaced(state: &AppState, database_id: &str) -> ApiResult<()> {
    if !state.snapshot_staging {
        return Ok(());
    }
    let Some(marks) = load_marks(state, database_id).await? else {
        return Ok(());
    };
    let db = gate::parse_id(database_id, error_fields::DATABASE_ID)?;
    let grants = state.grants.lock().await;
    let Some(creation) = grants.creation(&db) else {
        return Ok(());
    };
    let owner = creation.owner.to_hex();
    drop(grants);
    let stream = SNAPSHOT_STREAM.to_hex();
    let Some(current) = state.store.heads.head_seq(database_id, &owner, &stream) else {
        return Ok(());
    };
    if current <= marks.snapshot_seq {
        return Ok(());
    }
    for digest in &marks.digests {
        let _ = state.store.drop_blob(database_id, digest).await?;
    }
    let path = marks_path(state, database_id);
    let _ = fs::remove_file(&path).await;
    Ok(())
}

fn marks_path(state: &AppState, database_id: &str) -> std::path::PathBuf {
    state.store.staging_dir(database_id).join(MARKS_FILE)
}

async fn load_marks(state: &AppState, database_id: &str) -> ApiResult<Option<RetireMarks>> {
    match fs::read(marks_path(state, database_id)).await {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(ApiError::unavailable(error_fields::DATA_DIR)),
    }
}

async fn save_marks(state: &AppState, database_id: &str, marks: &RetireMarks) -> ApiResult<()> {
    let dir = state.store.staging_dir(database_id);
    fs::create_dir_all(&dir)
        .await
        .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    let bytes =
        serde_json::to_vec(marks).map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
    atomic_write(&marks_path(state, database_id), &bytes).await
}
