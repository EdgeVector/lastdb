//! Write-once mailbox objects at `m/<address>`: the local stand-in for LastDB Cloud's
//! mailbox host, so two embedded nodes on loopback can exchange sealed objects.
//!
//! Not a protocol route. Objects are opaque: the relay never opens them. A different
//! object at an address that holds one is HTTP 409, as the cloud's write-once key is;
//! the same bytes again succeed, so a lost reply can be retried. There is no account,
//! voucher, or lifecycle here: this relay is a single-process local harness.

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
    let _guard = state.mailbox_lock.lock().await;
    let folder = state.store.root().join("mailbox");
    let path = folder.join(&address);
    match tokio::fs::read(&path).await {
        Ok(existing) if existing == body.as_ref() => return StatusCode::OK.into_response(),
        Ok(_) => return StatusCode::CONFLICT.into_response(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
    let temporary = folder.join(format!("{address}.new"));
    let stored = async {
        tokio::fs::create_dir_all(&folder).await?;
        tokio::fs::write(&temporary, &body).await?;
        tokio::fs::rename(&temporary, &path).await
    }
    .await;
    match stored {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub(crate) async fn mailbox_get(
    State(state): State<Arc<AppState>>,
    Path(address): Path<String>,
) -> Response {
    if !valid(&address) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = state.store.root().join("mailbox").join(&address);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            StatusCode::NOT_FOUND.into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
