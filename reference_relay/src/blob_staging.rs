//! Snapshot staging stand-in for local proofs (`--snapshot-staging`).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::response::{IntoResponse, Response};
use axum::Json;
use mutation_log::Operation;
use relay_protocol::snapshot_staging::{MarkRetireAnswer, Request as StagingRequest, MARK_BATCH};
use relay_protocol::{error_fields, BlobDropRequest};

use crate::auth::Caller;
use crate::blob_sweep::collect_fence_tokens;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_body, AppState};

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
    let held: BTreeMap<_, _> = state
        .store
        .blobs_of(&envelope.database_id)
        .await?
        .into_iter()
        .collect();
    let mut marked = 0u64;
    let mut marked_bytes = 0u64;
    let mut skipped = 0u64;
    for digest in &mark.blob_id {
        match held.get(digest) {
            Some(&bytes) => {
                marked += 1;
                marked_bytes = marked_bytes.saturating_add(bytes);
            }
            None => skipped += 1,
        }
    }
    Ok(MarkRetireAnswer {
        marked,
        marked_bytes,
        skipped,
        retire_bytes: marked_bytes,
        staged_bytes: 0,
    })
}
