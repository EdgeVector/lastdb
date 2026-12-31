//! The presigned transfer routes of `blob.put` and `blob.get`, this reference relay's object-store
//! stand-in (`presign::BLOB_UPLOAD_PATH`, `presign::BLOB_BYTES_PATH`), not protocol routes. Bodies
//! move in chunks, so the relay's memory does not grow with the size of the blob.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::stream::BoxStream;
use futures::StreamExt;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use relay_protocol::error_fields;

use crate::error::ApiResult;
use crate::handlers::AppState;
use crate::presign;
use crate::store::now_ms;

/// Bytes read from disk per chunk of a download.
const CHUNK_BYTES: usize = 64 * 1024;

/// The smallest upload that `--upload-bytes-per-second` and `--upload-stall-after` apply to, and
/// the smallest download that `--download-bytes-per-second` applies to.
const PROOF_MIN_BYTES: u64 = 256 * 1024;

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
    let chunks = upload_chunks(&state, &headers, body).await?;
    state
        .store
        .stage_put(&state.blob_lock, &database_id, &token, checksum, chunks)
        .await?;
    Ok(StatusCode::OK)
}

/// The chunks of an upload body, with the slow or broken uplink that a proof asked for.
pub(crate) async fn upload_chunks(
    state: &AppState,
    headers: &HeaderMap,
    body: Body,
) -> ApiResult<BoxStream<'static, Result<Bytes, axum::Error>>> {
    let large = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length >= PROOF_MIN_BYTES);
    // The first `upload_slow_connections` large uploads (every one when it is not set) are read
    // at `upload_bytes_per_second`.
    let rate = state.upload_bytes_per_second.filter(|_| {
        large
            && state
                .upload_slow_connections
                .is_none_or(|slow| state.uploads_seen.fetch_add(1, Ordering::SeqCst) < slow)
    });
    let stall_after = state.upload_stall_after.filter(|_| large);
    let mut close_after = None;
    match state.upload_fault.as_deref() {
        Some("400") if large => {
            let mut body = body.into_data_stream();
            while body.next().await.is_some() {}
            return Err(crate::error::ApiError::invalid(error_fields::BLOB_ID));
        }
        Some("close-once") if large && !state.upload_fault_done.swap(true, Ordering::SeqCst) => {
            close_after = Some(PROOF_MIN_BYTES / 2);
        }
        _ => {}
    }
    let mut seen = 0u64;
    let chunks = body.into_data_stream().then(move |chunk| {
        let len = chunk.as_ref().map_or(0, |bytes| bytes.len() as u64);
        if close_after.is_some_and(|after| seen >= after) {
            eprintln!("relay upload_closed");
            panic!("reference_relay: --upload-fault close-once closes this connection");
        }
        let stalled = stall_after.is_some_and(|after| seen >= after);
        seen += len;
        pace_chunk(chunk, len, stalled, rate)
    });
    Ok(chunks.boxed())
}

async fn pace_chunk(
    chunk: Result<Bytes, axum::Error>,
    len: u64,
    stalled: bool,
    rate: Option<u64>,
) -> Result<Bytes, axum::Error> {
    if stalled {
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
    } else if let Some(rate) = rate.filter(|rate| *rate > 0) {
        tokio::time::sleep(std::time::Duration::from_millis(len * 1000 / rate)).await;
    }
    chunk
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
    let asked = range_start(&headers).filter(|_| !state.download_ignore_range);
    let rate = download_rate(&state, len);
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
    let chunks =
        futures::stream::unfold(file, read_chunk).then(move |chunk| pace_download(chunk, rate));
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, (len - start).to_string()),
            (header::ACCEPT_RANGES, "bytes".to_owned()),
        ],
        Body::from_stream(chunks),
    )
        .into_response();
    if asked.is_some() {
        if let Ok(value) = format!("bytes {start}-{}/{len}", len - 1).parse() {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
    }
    Ok(response)
}

/// Proof only: the first `download_slow_connections` large downloads (every one when it is not
/// set) are sent at `download_bytes_per_second`.
fn download_rate(state: &AppState, len: u64) -> Option<u64> {
    state.download_bytes_per_second.filter(|_| {
        len >= PROOF_MIN_BYTES
            && state
                .download_slow_connections
                .is_none_or(|slow| state.downloads_seen.fetch_add(1, Ordering::SeqCst) < slow)
    })
}

/// A whole file of `len` bytes as a response body, read in chunks.
pub(crate) fn send_file(state: &AppState, file: tokio::fs::File, len: u64) -> Body {
    let rate = download_rate(state, len);
    Body::from_stream(
        futures::stream::unfold(file, read_chunk).then(move |chunk| pace_download(chunk, rate)),
    )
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

async fn pace_download(
    chunk: Result<Bytes, std::io::Error>,
    rate: Option<u64>,
) -> Result<Bytes, std::io::Error> {
    if let (Ok(bytes), Some(rate)) = (&chunk, rate.filter(|rate| *rate > 0)) {
        let millis = bytes.len() as u64 * 1000 / rate;
        tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
    }
    chunk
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
