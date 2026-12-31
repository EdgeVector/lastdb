//! The presigned transfer routes of `blob.put` and `blob.get`, this reference relay's object-store
//! stand-in (`presign::BLOB_UPLOAD_PATH`, `presign::BLOB_BYTES_PATH`), not protocol routes. Bodies
//! move in chunks, so the relay's memory does not grow with the size of the blob.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use relay_protocol::error_fields;

use crate::error::ApiResult;
use crate::handlers::AppState;
use crate::presign;
use crate::store::now_ms;

/// Bytes read from disk per chunk of a download.
const CHUNK_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SignedQuery {
    e: u64,
    s: String,
}

/// `PUT {BLOB_UPLOAD_PATH}/{database_id}/{token}`: the body is streamed to staging.
/// Requires a valid presigned query (`e`, `s`) and `x-amz-checksum-sha256`.
pub(crate) async fn blob_upload(
    State(state): State<Arc<AppState>>,
    Path((database_id, token)): Path<(String, String)>,
    Query(q): Query<SignedQuery>,
    headers: HeaderMap,
    body: Body,
) -> ApiResult<StatusCode> {
    presign::check_put(&state.secret, &database_id, &token, q.e, &q.s, now_ms())?;
    let checksum = headers
        .get(relay_protocol::CHECKSUM_SHA256_HEADER)
        .and_then(|value| value.to_str().ok());
    state
        .store
        .stage_put(
            &state.blob_lock,
            &database_id,
            &token,
            checksum,
            body.into_data_stream(),
        )
        .await?;
    Ok(StatusCode::OK)
}

/// `GET {BLOB_BYTES_PATH}/{database_id}/{blob_id}`: the file is streamed from disk. A
/// `Range: bytes=<start>-` header is honoured the way an object store does: HTTP 206 with the
/// bytes from `start` on and a `Content-Range`, or 416 when `start` is at or past the end.
pub(crate) async fn blob_bytes(
    State(state): State<Arc<AppState>>,
    Path((database_id, blob_id)): Path<(String, String)>,
    Query(q): Query<SignedQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    presign::check_get(&state.secret, &database_id, &blob_id, q.e, &q.s, now_ms())?;
    let (mut file, len) = {
        let _blob_guard = state.blob_lock.lock().await;
        state.store.open_blob(&database_id, &blob_id).await?
    };
    let asked = range_start(&headers);
    let start = match asked {
        Some(start) if start >= len => {
            return Ok((
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{len}"))],
            )
                .into_response());
        }
        Some(start) => {
            file.seek(std::io::SeekFrom::Start(start))
                .await
                .map_err(|_| crate::error::ApiError::not_found(error_fields::BLOB_SHA256))?;
            start
        }
        None => 0,
    };
    let status = if asked.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    eprintln!(
        "relay download_status={} download_start={start} download_bytes={}",
        status.as_u16(),
        len - start
    );
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, (len - start).to_string()),
            (header::ACCEPT_RANGES, "bytes".to_owned()),
        ],
        send_file(file),
    )
        .into_response();
    if asked.is_some() {
        if let Ok(value) = format!("bytes {start}-{}/{len}", len - 1).parse() {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
    }
    Ok(response)
}

/// The rest of a file as a response body, read in chunks.
pub(crate) fn send_file(file: tokio::fs::File) -> Body {
    Body::from_stream(futures::stream::unfold(file, read_chunk))
}

/// The `<start>` of a `Range: bytes=<start>-` header. Any other form is not a range this
/// stand-in serves, so the whole file is sent, as HTTP permits.
fn range_start(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get(header::RANGE)?.to_str().ok()?;
    value
        .trim()
        .strip_prefix("bytes=")?
        .strip_suffix('-')?
        .parse()
        .ok()
}

async fn read_chunk(
    mut file: tokio::fs::File,
) -> Option<(Result<Bytes, std::io::Error>, tokio::fs::File)> {
    let mut buf = vec![0u8; CHUNK_BYTES];
    match file.read(&mut buf).await {
        Ok(0) => None,
        Ok(n) => {
            buf.truncate(n);
            Some((Ok(Bytes::from(buf)), file))
        }
        Err(error) => Some((Err(error), file)),
    }
}
