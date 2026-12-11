//! Write-once mailbox objects at `m/<address>`: the local stand-in for LastDB Cloud's
//! mailbox host, so two embedded nodes on loopback can exchange sealed objects.
//!
//! Not a protocol route. Objects are opaque: the relay never opens them. A different
//! object at an address that holds one is HTTP 409, as the cloud's write-once key is;
//! the same bytes again succeed, so a lost reply can be retried. There is no account,
//! voucher, or lifecycle here: this relay is a single-process local harness, and the
//! objects live in its memory for the life of the process. No request value names a file.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::handlers::AppState;

/// The route of one object.
pub(crate) const MAILBOX_PATH: &str = "/m/{address}";
/// LastDB Cloud's mailbox object cap (`MAX_MAILBOX_UPLOAD_BYTES`).
pub(crate) const MAX_OBJECT_BYTES: usize = 64 * 1024;

fn valid(address: &str) -> bool {
    address.len() == 64
        && address
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        && address.bytes().any(|byte| byte != b'0')
}

pub(crate) async fn mailbox_put(
    State(state): State<Arc<AppState>>,
    Path(address): Path<String>,
    body: Bytes,
) -> Response {
    if !valid(&address) || body.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if body.len() > MAX_OBJECT_BYTES {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let mut objects = state.mailbox.lock().await;
    match objects.get(&address) {
        Some(existing) if existing == &body => StatusCode::OK.into_response(),
        Some(_) => StatusCode::CONFLICT.into_response(),
        None => {
            objects.insert(address, body);
            StatusCode::CREATED.into_response()
        }
    }
}

pub(crate) async fn mailbox_get(
    State(state): State<Arc<AppState>>,
    Path(address): Path<String>,
) -> Response {
    if !valid(&address) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match state.mailbox.lock().await.get(&address) {
        Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
