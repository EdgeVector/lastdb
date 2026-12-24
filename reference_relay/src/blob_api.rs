//! `blob.put` and `blob.get` handlers.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use axum::Json;
use mutation_log::{DatabaseId, NodeKey, Operation};
use relay_protocol::{
    checksum_sha256_header, error_fields, BlobGet, BlobGetAnswer, BlobPutAnswer, BlobPutRequest,
    BlobPutStage, Upload, CHECKSUM_SHA256_HEADER, MAX_SEGMENT_BYTES,
};
use serde_json::Value;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_body, parse_verified, AppState};
use crate::presign;
use crate::store::{now_ms, require_hex64};

pub(crate) async fn blob_put(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<BlobPutAnswer>> {
    let (req, stage) = parse_blob_put(&body)?;
    verified.check_database(&req.database_id)?;
    require_hex64(&req.database_id, error_fields::DATABASE_ID)?;
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    state.check_blob_put(&db, &caller).await?;
    req.check(None)?;
    match stage {
        Some(BlobPutStage::Begin) => {
            blob_begin_with_limit(&state, &req, &headers, state.max_blob_bytes).await
        }
        Some(BlobPutStage::Commit) => {
            let _blob_guard = state.blob_lock.lock().await;
            state
                .store
                .stage_commit(&req.database_id, &req.blob_id, req.bytes)
                .await?;
            Ok(Json(BlobPutAnswer {
                stage: BlobPutStage::Commit,
                blob_id: req.blob_id,
                upload: None,
            }))
        }
        None => Err(ApiError::invalid(error_fields::STAGE)),
    }
}

/// `/relay/v5/log/put`: signed begin/commit for snapshots, manifests, and per-stream segments.
/// Submit-only members may stage and commit validated proposal segments only.
pub(crate) async fn log_put(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<BlobPutAnswer>> {
    let (req, stage) = parse_blob_put(&body)?;
    verified.check_database(&req.database_id)?;
    require_hex64(&req.database_id, error_fields::DATABASE_ID)?;
    let purpose = headers
        .get(relay_protocol::snapshot_staging::PURPOSE_HEADER)
        .and_then(|value| value.to_str().ok());
    if purpose == Some(relay_protocol::snapshot_staging::PURPOSE_SNAPSHOT)
        && !state.snapshot_staging
    {
        return Err(ApiError::invalid("upload.purpose"));
    }
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let proposals_only = state.check_log_put(&db, &caller).await?;
    req.check(None)?;
    let max_bytes = if proposals_only {
        Some(
            state
                .max_blob_bytes
                .map_or(MAX_SEGMENT_BYTES, |limit| limit.min(MAX_SEGMENT_BYTES)),
        )
    } else {
        state.max_blob_bytes
    };
    match stage {
        Some(BlobPutStage::Begin) => blob_begin_with_limit(&state, &req, &headers, max_bytes).await,
        Some(BlobPutStage::Commit) => {
            if proposals_only && req.bytes > MAX_SEGMENT_BYTES {
                return Err(ApiError::invalid(error_fields::BYTES));
            }
            let _blob_guard = state.blob_lock.lock().await;
            if proposals_only {
                verify_staged_proposal_segment(&state, &db, &caller, &req).await?;
            }
            state
                .store
                .stage_commit(&req.database_id, &req.blob_id, req.bytes)
                .await?;
            Ok(Json(BlobPutAnswer {
                stage: BlobPutStage::Commit,
                blob_id: req.blob_id,
                upload: None,
            }))
        }
        None => Err(ApiError::invalid(error_fields::STAGE)),
    }
}

async fn verify_staged_proposal_segment(
    state: &AppState,
    db: &DatabaseId,
    caller: &NodeKey,
    req: &BlobPutRequest,
) -> ApiResult<()> {
    if state
        .store
        .blob_exists(&req.database_id, &req.blob_id, req.bytes)
    {
        return Ok(());
    }
    let Some(bytes) = state
        .store
        .read_staged_blob(&req.database_id, &req.blob_id)
        .await?
    else {
        return Err(ApiError::not_found(error_fields::BLOB_ID));
    };
    let entries = relay_protocol::parse_proposal_segment(&req.database_id, &bytes)
        .map_err(ApiError::invalid)?;
    let grants = state.grants.lock().await;
    for entry in &entries {
        gate::admit(&grants, db, caller, Operation::Deposit(entry))?;
    }
    crate::handlers::check_member_time(grants.creation(db), caller, &entries)
}

async fn blob_begin_with_limit(
    state: &AppState,
    req: &BlobPutRequest,
    headers: &HeaderMap,
    max_bytes: Option<u64>,
) -> ApiResult<Json<BlobPutAnswer>> {
    req.check(max_bytes)?;
    let token = {
        let _blob_guard = state.blob_lock.lock().await;
        if state
            .store
            .has_blob(&req.database_id, &req.blob_id, req.bytes)
            .await?
        {
            return Ok(Json(BlobPutAnswer {
                stage: BlobPutStage::Begin,
                blob_id: req.blob_id.clone(),
                upload: None,
            }));
        }
        state
            .store
            .stage_begin(&req.database_id, &req.blob_id, req.bytes)
            .await?
    };
    let (url, expires_at_ms) = presign::make_put_url(
        &presign::blob_origin(state.listen_addr, headers),
        &state.secret,
        &req.database_id,
        &token,
        now_ms(),
    );
    let checksum = checksum_sha256_header(&req.blob_id)
        .ok_or_else(|| ApiError::invalid(error_fields::BLOB_ID))?;
    let headers = BTreeMap::from([
        (
            "content-type".to_owned(),
            "application/octet-stream".to_owned(),
        ),
        (CHECKSUM_SHA256_HEADER.to_owned(), checksum),
    ]);
    Ok(Json(BlobPutAnswer {
        stage: BlobPutStage::Begin,
        blob_id: req.blob_id.clone(),
        upload: Some(Upload {
            url,
            headers,
            expires_at_ms,
        }),
    }))
}

pub(crate) async fn blob_get(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<BlobGetAnswer>> {
    let req = parse_verified::<BlobGet>(&verified, &body)?;
    require_hex64(&req.database_id, error_fields::DATABASE_ID)?;
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    state.check_read(&db, &caller).await?;
    req.check()?;
    let (bytes, _) = {
        let _blob_guard = state.blob_lock.lock().await;
        state
            .store
            .blob_meta(&req.database_id, &req.blob_id)
            .await?
    };
    if bytes == 0 {
        return Err(ApiError::not_found(error_fields::BLOB_SHA256));
    }
    let (url, expires_at_ms) = presign::make_get_url(
        &presign::blob_origin(state.listen_addr, &headers),
        &state.secret,
        &req.database_id,
        &req.blob_id,
        now_ms(),
    );
    Ok(Json(BlobGetAnswer {
        url,
        headers: BTreeMap::new(),
        expires_at_ms,
        bytes,
        blob_id: req.blob_id,
    }))
}

/// A `blob.put` body and its stage. A `stage` string other than `begin` or `commit` parses with
/// no stage, so it is refused as field `stage` after the checks before it.
fn parse_blob_put(body: &[u8]) -> ApiResult<(BlobPutRequest, Option<BlobPutStage>)> {
    if let Ok(req) = serde_json::from_slice::<BlobPutRequest>(body) {
        let stage = Some(req.stage);
        return Ok((req, stage));
    }
    let mut value: Value = parse_body(body)?;
    let Some(stage) = value.get_mut("stage").filter(|stage| stage.is_string()) else {
        return Err(ApiError::invalid(error_fields::BODY));
    };
    *stage = Value::from("begin");
    let req = serde_json::from_value(value).map_err(|_| ApiError::invalid(error_fields::BODY))?;
    Ok((req, None))
}
