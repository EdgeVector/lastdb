//! The object-store stand-in of Direct Sync: presigned create-only uploads, and plain reads that
//! no cache answers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use relay_protocol::{error_fields, CHECKSUM_SHA256_HEADER};
use serde::Deserialize;
use tokio::fs;

use crate::blob_http::{send_file, upload_chunks};
use crate::blob_store::{receive, PartGuard};
use crate::error::{ApiError, ApiResult};
use crate::handlers::AppState;
use crate::presign;
use crate::store::now_ms;

static PARTS: AtomicU64 = AtomicU64::new(1);

const NO_STORE: [(header::HeaderName, &str); 1] = [(header::CACHE_CONTROL, "no-store")];

#[derive(Deserialize)]
pub(super) struct SignedQuery {
    e: u64,
    s: String,
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// `PUT {OBJECT_UPLOAD_PATH}/{key}`. The URL is signed for one key, length and digest, and an
/// object that is there stays (HTTP 412).
pub(super) async fn upload(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Query(query): Query<SignedQuery>,
    headers: HeaderMap,
    body: Body,
) -> ApiResult<StatusCode> {
    let bytes = header_text(&headers, header::CONTENT_LENGTH.as_str())
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| ApiError::invalid(error_fields::BYTES))?;
    let checksum = header_text(&headers, CHECKSUM_SHA256_HEADER)
        .ok_or_else(|| ApiError::invalid(CHECKSUM_SHA256_HEADER))?;
    if header_text(&headers, header::IF_NONE_MATCH.as_str()) != Some("*") {
        return Err(ApiError::invalid(header::IF_NONE_MATCH.as_str()));
    }
    let claim = presign::object_claim(bytes, checksum);
    presign::check_object(&state.secret, &key, &claim, query.e, &query.s, now_ms())?;

    let part = state.cloud_log.parts_dir().await?.join(format!(
        "{}-{}",
        now_ms(),
        PARTS.fetch_add(1, Ordering::Relaxed)
    ));
    let _part = PartGuard::new(part.clone());
    let mut chunks = upload_chunks(&state, &headers, body).await?;
    let (count, digest) = receive(&part, &mut chunks, bytes).await?;
    if count != bytes {
        return Err(ApiError::invalid(error_fields::BYTES));
    }
    if relay_protocol::checksum_sha256_header(&digest).as_deref() != Some(checksum) {
        return Err(ApiError::invalid(CHECKSUM_SHA256_HEADER));
    }
    if state.cloud_log.adopt_object(&key, &part).await? {
        Ok(StatusCode::OK)
    } else {
        Ok(StatusCode::PRECONDITION_FAILED)
    }
}

/// `GET /r2-sync/{key}`. A missing object is 404 and nothing else is.
pub(super) async fn read(State(state): State<Arc<AppState>>, Path(key): Path<String>) -> Response {
    let missing = || (StatusCode::NOT_FOUND, NO_STORE).into_response();
    let Some(path) = state.cloud_log.object_path(&format!("r2-sync/{key}")) else {
        return missing();
    };
    let file = match fs::File::open(&path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return missing(),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let Ok(held) = file.metadata().await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if !held.is_file() {
        return missing();
    }
    let written = held
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |time| time.as_nanos());
    let etag = format!("\"{:x}-{written:x}\"", held.len());
    (
        StatusCode::OK,
        NO_STORE,
        [
            (header::ETAG, etag),
            (header::CONTENT_LENGTH, held.len().to_string()),
        ],
        send_file(&state, file, held.len()),
    )
        .into_response()
}
