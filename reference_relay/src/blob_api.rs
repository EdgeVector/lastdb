//! `attachment/put` and `attachment/get` handlers.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use axum::Json;
use relay_protocol::{
    checksum_sha256_header, error_fields, AttachmentGet, BlobGetAnswer, BlobPutAnswer,
    BlobPutRequest, BlobPutStage, Upload, CHECKSUM_SHA256_HEADER,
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
        Some(BlobPutStage::Begin) => begin(&state, &req, &headers).await,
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

async fn begin(
    state: &AppState,
    req: &BlobPutRequest,
    headers: &HeaderMap,
) -> ApiResult<Json<BlobPutAnswer>> {
    req.check(state.max_blob_bytes)?;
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
    let req = parse_verified::<AttachmentGet>(&verified, &body)?;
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
